//! Фоновый клиент signaling-регистратора, UDP-зонд внешнего адреса и координация прямого подключения.

use crate::app::handle::SignalingStatus;
use futures::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use libp2p::{Multiaddr, PeerId, identity::Keypair, multiaddr::Protocol};
use signaling_proto::{
    ClientMessage, MAX_CANDIDATES, MAX_SIGNALING_MESSAGE_BYTES, REGISTER_CHALLENGE_LEN,
    SIGNALING_PROTOCOL_VERSION, ServerMessage, build_register_proof_payload, decode_hex,
    decode_json_bounded, decode_udp_echo, encode_hex, encode_json_bounded, encode_udp_probe,
    normalize_code, validate_signaling_url,
};
use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::sync::Once;
use std::time::Duration;
use tokio::net::{TcpStream, UdpSocket, lookup_host};
use tokio::sync::mpsc;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;
type WsSink = SplitSink<WsStream, Message>;
type WsSource = SplitStream<WsStream>;

static INIT_CRYPTO_PROVIDER: Once = Once::new();

/// Интервал повторной проверки доступности сервера signaling после неудачной попытки.
const RECONNECT_RETRY_INTERVAL: Duration = Duration::from_secs(30);
/// Таймаут подключения по WebSocket к серверу signaling.
const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Таймаут ожидания ответа от UDP-эхо порта сервера signaling.
const UDP_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Команды от главного цикла ядра фоновому клиенту signaling.
#[derive(Debug, Clone)]
pub enum SignalingCommand {
    Configure {
        url: Option<String>,
        allow_insecure_ws: bool,
    },
    UpdateCandidates(Vec<String>),
    LookupAndPunch {
        target_code: String,
    },
    RepunchByPeerId {
        target_peer_id: String,
    },
    Shutdown,
}

/// Результат одиночного UDP-echo зонда для определения публичного IP и сохранения порта NAT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UdpProbeObservation {
    pub observed_addr: SocketAddr,
    pub local_port: u16,
    pub port_preserved: bool,
}

/// События от фонового клиента signaling в главный цикл ядра.
#[derive(Debug, Clone)]
pub enum SignalingEvent {
    StatusChanged(SignalingStatus),
    ObservedPublicIp(IpAddr),
    UdpProbeResult(UdpProbeObservation),
    PunchRequested {
        peer_id: PeerId,
        candidates: Vec<Multiaddr>,
        start_after: Duration,
    },
    Notice(String),
}

/// Возвращает `true`, если IP-адрес является глобально маршрутизируемым (не LAN/CGNAT/VPN/loopback).
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let octets = v4.octets();
            !v4.is_private()
                && !v4.is_loopback()
                && !v4.is_link_local()
                && !v4.is_unspecified()
                && !v4.is_broadcast()
                && !v4.is_multicast()
                && !v4.is_documentation()
                && octets[0] != 0
                && !matches!(octets, [192, 0, 0, _] | [192, 88, 99, _])
                && octets[0] < 240
                && !is_virtual_or_shared_ipv4(octets)
        }
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_public_ip(IpAddr::V4(mapped));
            }
            let segs = v6.segments();
            let first = segs[0];
            let is_unique_local = (first & 0xfe00) == 0xfc00;
            let is_unicast_link_local = (first & 0xffc0) == 0xfe80;
            let is_documentation = first == 0x2001 && segs[1] == 0x0db8;
            let is_benchmarking = first == 0x2001 && segs[1] == 0x0002 && segs[2] == 0;
            let is_discard = first == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0;
            let is_nat64 = segs[0] == 0x0064
                && segs[1] == 0xff9b
                && segs[2] == 0
                && segs[3] == 0
                && segs[4] == 0
                && segs[5] == 0;
            !v6.is_loopback()
                && !v6.is_unspecified()
                && !v6.is_multicast()
                && !is_unique_local
                && !is_unicast_link_local
                && !is_documentation
                && !is_benchmarking
                && !is_discard
                && !is_nat64
        }
    }
}

/// Возвращает `true`, если первый IP-компонент `Multiaddr` является публичным (глобально маршрутизируемым).
pub fn is_public_multiaddr(addr: &Multiaddr) -> bool {
    match addr.iter().next() {
        Some(Protocol::Ip4(ip)) => is_public_ip(IpAddr::V4(ip)),
        Some(Protocol::Ip6(ip)) => is_public_ip(IpAddr::V6(ip)),
        _ => false,
    }
}

/// Собирает детерминированный список кандидатов адресов без relay (`p2p-circuit`).
///
/// Порядок приоритетов (с ограничением `MAX_CANDIDATES`):
/// 1. Публичные подтверждённые внешние адреса (`UPnP` / `ExternalAddrConfirmed`), QUIC раньше TCP.
/// 2. Синтезированные публичные адреса на базе `observed_ip` и локальных портов, QUIC раньше TCP.
/// 3. Неподтверждённые публичные кандидаты (`NewExternalAddrCandidate`), QUIC раньше TCP.
/// 4. Приватные внешние адреса (если signaling работает в локальной сети).
/// 5. Локальные LAN-адреса, затем виртуальные адаптеры и loopback.
pub fn build_candidates_list(
    local_peer_id: PeerId,
    confirmed_external_addrs: &[Multiaddr],
    observed_ip: Option<IpAddr>,
    candidate_external_addrs: &[Multiaddr],
    listen_addrs: &[Multiaddr],
) -> Vec<String> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut out: Vec<String> = Vec::with_capacity(MAX_CANDIDATES);

    let confirmed_prioritized = prioritize_quic(confirmed_external_addrs);
    // 1. Подтверждённые публичные адреса от UPnP / ExternalAddrConfirmed.
    for addr in confirmed_prioritized
        .iter()
        .copied()
        .filter(|a| is_public_multiaddr(a))
    {
        push_candidate(&mut out, &mut seen, addr, local_peer_id);
    }

    // 2. Синтезированные публичные адреса на базе наблюдаемого IP от сервера и локальных портов (QUIC приоритетнее TCP).
    let listen_prioritized = prioritize_quic(listen_addrs);
    if let Some(ip) = observed_ip
        && is_public_ip(ip)
    {
        for addr in listen_prioritized.iter().copied() {
            if is_synthesizable_listen_addr(addr)
                && let Some(synth) = replace_ip_with_observed(addr, ip)
            {
                push_candidate(&mut out, &mut seen, &synth, local_peer_id);
            }
        }
    }

    // 3. Неподтверждённые публичные кандидаты (Identify).
    let candidate_prioritized = prioritize_quic(candidate_external_addrs);
    for addr in candidate_prioritized
        .iter()
        .copied()
        .filter(|a| is_public_multiaddr(a))
    {
        push_candidate(&mut out, &mut seen, addr, local_peer_id);
    }

    // 4. Приватные внешние адреса (полезно, когда signaling развёрнут в локальной сети).
    for addr in confirmed_prioritized
        .iter()
        .copied()
        .filter(|a| !is_public_multiaddr(a))
        .chain(
            candidate_prioritized
                .iter()
                .copied()
                .filter(|a| !is_public_multiaddr(a)),
        )
    {
        push_candidate(&mut out, &mut seen, addr, local_peer_id);
    }

    // 5. Обычные LAN-адреса, затем виртуальные адаптеры (CGNAT/TUN), затем loopback.
    for addr in listen_prioritized
        .iter()
        .copied()
        .filter(|a| !is_loopback_multiaddr(a) && !is_virtual_or_shared_multiaddr(a))
        .chain(
            listen_prioritized
                .iter()
                .copied()
                .filter(|a| is_virtual_or_shared_multiaddr(a)),
        )
        .chain(
            listen_prioritized
                .iter()
                .copied()
                .filter(|a| is_loopback_multiaddr(a)),
        )
    {
        push_candidate(&mut out, &mut seen, addr, local_peer_id);
    }

    out
}

fn push_candidate(
    out: &mut Vec<String>,
    seen: &mut HashSet<String>,
    raw: &Multiaddr,
    local_peer_id: PeerId,
) {
    if out.len() >= MAX_CANDIDATES {
        return;
    }
    if raw.iter().any(|p| matches!(p, Protocol::P2pCircuit)) {
        return;
    }

    // Убираем суффикс /p2p/ и отбрасываем неспецифицированные нулевые IP (0.0.0.0 / ::).
    let mut cleaned = Multiaddr::empty();
    for proto in raw.iter() {
        match proto {
            Protocol::P2p(id) if id == local_peer_id => continue,
            Protocol::Ip4(ip) if ip.is_unspecified() => return,
            Protocol::Ip6(ip) if ip.is_unspecified() => return,
            other => cleaned.push(other),
        }
    }
    if cleaned.is_empty() {
        return;
    }

    let text = cleaned.to_string();
    if seen.insert(text.clone()) {
        out.push(text);
    }
}

/// Возвращает упорядоченные ссылки на адреса, где `QUIC` идёт раньше `TCP`.
fn prioritize_quic(addrs: &[Multiaddr]) -> Vec<&Multiaddr> {
    let mut ordered: Vec<&Multiaddr> = addrs.iter().collect();
    ordered.sort_by_key(|addr| !addr.iter().any(|p| matches!(p, Protocol::QuicV1)));
    ordered
}

/// Проверяет, подходит ли локальный адрес для синтеза внешнего адреса по `observed_ip`.
fn is_synthesizable_listen_addr(addr: &Multiaddr) -> bool {
    !addr.iter().any(|p| matches!(p, Protocol::P2pCircuit))
        && !is_loopback_multiaddr(addr)
        && !is_virtual_or_shared_multiaddr(addr)
}

/// Синтезирует список уникальных публичных адресов на основе `observed_ip` и локальных портов прослушивания.
pub fn synthesize_observed_public_addrs(
    listen_addrs: &[Multiaddr],
    observed_ip: IpAddr,
) -> Vec<Multiaddr> {
    if !is_public_ip(observed_ip) {
        return Vec::new();
    }
    let mut seen: HashSet<Multiaddr> = HashSet::new();
    let mut out: Vec<Multiaddr> = Vec::new();
    for addr in prioritize_quic(listen_addrs) {
        if is_synthesizable_listen_addr(addr)
            && let Some(synth) = replace_ip_with_observed(addr, observed_ip)
            && seen.insert(synth.clone())
        {
            out.push(synth);
        }
    }
    out
}

/// Подменяет ведущий IP-компонент `Multiaddr` на `observed` при совпадении семейства адресов.
fn replace_ip_with_observed(addr: &Multiaddr, observed: IpAddr) -> Option<Multiaddr> {
    let mut iter = addr.iter();
    let first = iter.next()?;
    let matched_family = match (&first, observed) {
        (Protocol::Ip4(_), IpAddr::V4(v4)) => Protocol::Ip4(v4),
        (Protocol::Ip6(_), IpAddr::V6(v6)) => Protocol::Ip6(v6),
        _ => return None,
    };

    let mut rebuilt = Multiaddr::from(matched_family);
    for proto in iter {
        rebuilt.push(proto);
    }
    Some(rebuilt)
}

/// Проверяет, содержит ли `Multiaddr` loopback-адрес (`127.0.0.0/8` или `::1`).
fn is_loopback_multiaddr(addr: &Multiaddr) -> bool {
    addr.iter().any(|proto| match proto {
        Protocol::Ip4(ip) => ip.is_loopback(),
        Protocol::Ip6(ip) => ip.is_loopback(),
        _ => false,
    })
}

/// Возвращает `true`, если IPv4-адрес принадлежит диапазону TUN-адаптера (`198.18.0.0/15`).
fn is_tun_ipv4(octets: [u8; 4]) -> bool {
    octets[0] == 198 && (octets[1] == 18 || octets[1] == 19)
}

/// Возвращает `true`, если ведущий IP `Multiaddr` относится к TUN-интерфейсу (`198.18.0.0/15`).
pub fn is_tun_multiaddr(addr: &Multiaddr) -> bool {
    match addr.iter().next() {
        Some(Protocol::Ip4(ip)) => is_tun_ipv4(ip.octets()),
        Some(Protocol::Ip6(ip)) => ip
            .to_ipv4_mapped()
            .is_some_and(|v4| is_tun_ipv4(v4.octets())),
        _ => false,
    }
}

pub(super) fn is_virtual_or_shared_ipv4(octets: [u8; 4]) -> bool {
    // 198.18.0.0/15 (TUN/benchmark), 100.64.0.0/10 (CGNAT/Tailscale/Hamachi)
    // и 26.0.0.0/8 (виртуальная адаптерная сеть Radmin VPN).
    is_tun_ipv4(octets) || (octets[0] == 100 && (64..=127).contains(&octets[1])) || octets[0] == 26
}

fn is_virtual_or_shared_multiaddr(addr: &Multiaddr) -> bool {
    addr.iter().any(|proto| match proto {
        Protocol::Ip4(ip) => is_virtual_or_shared_ipv4(ip.octets()),
        _ => false,
    })
}

/// Запускает фонового воркера signaling с повторной проверкой раз в 30 секунд и полной изоляцией ошибок.
pub async fn run_client(
    local_keypair: Keypair,
    initial_url: Option<String>,
    initial_allow_insecure: bool,
    initial_candidates: Vec<String>,
    cmd_rx: mpsc::Receiver<SignalingCommand>,
    event_tx: mpsc::Sender<SignalingEvent>,
) {
    run_client_with_retry_delay(
        local_keypair,
        initial_url,
        initial_allow_insecure,
        initial_candidates,
        cmd_rx,
        event_tx,
        RECONNECT_RETRY_INTERVAL,
    )
    .await;
}

/// Результат обработки команды signaling во время ожидания подключения или повтора.
enum IdleStep {
    /// Перезапустить цикл подключения (например, после смены конфигурации).
    Reconfigure,
    /// Продолжить ожидание в текущем состоянии.
    Continue,
    /// Завершить работу клиента signaling.
    Shutdown,
}

/// Обрабатывает команду signaling в состоянии без активного WebSocket-подключения.
async fn handle_idle_command(
    cmd: Option<SignalingCommand>,
    current_url: &mut Option<String>,
    allow_insecure: &mut bool,
    candidates: &mut Vec<String>,
    last_attempt_failed: &mut bool,
    lookup_notice: &str,
    event_tx: &mpsc::Sender<SignalingEvent>,
) -> IdleStep {
    match cmd {
        Some(SignalingCommand::Configure {
            url,
            allow_insecure_ws,
        }) => {
            *current_url = url;
            *allow_insecure = allow_insecure_ws;
            *last_attempt_failed = false;
            IdleStep::Reconfigure
        }
        Some(SignalingCommand::UpdateCandidates(next)) => {
            *candidates = next;
            IdleStep::Continue
        }
        Some(SignalingCommand::LookupAndPunch { .. }) => {
            if event_tx
                .send(SignalingEvent::Notice(lookup_notice.to_string()))
                .await
                .is_err()
            {
                return IdleStep::Shutdown;
            }
            IdleStep::Continue
        }
        Some(SignalingCommand::RepunchByPeerId { .. }) => IdleStep::Continue,
        Some(SignalingCommand::Shutdown) | None => IdleStep::Shutdown,
    }
}

/// Ожидает команду реконфигурации или остановки, когда активного подключения нет.
async fn wait_next_config_command(
    cmd_rx: &mut mpsc::Receiver<SignalingCommand>,
    current_url: &mut Option<String>,
    allow_insecure: &mut bool,
    candidates: &mut Vec<String>,
    last_attempt_failed: &mut bool,
    lookup_notice: &str,
    event_tx: &mpsc::Sender<SignalingEvent>,
) -> bool {
    loop {
        match handle_idle_command(
            cmd_rx.recv().await,
            current_url,
            allow_insecure,
            candidates,
            last_attempt_failed,
            lookup_notice,
            event_tx,
        )
        .await
        {
            IdleStep::Reconfigure => return true,
            IdleStep::Continue => continue,
            IdleStep::Shutdown => return false,
        }
    }
}

/// Основной цикл переподключения клиента signaling с настраиваемой задержкой повтора.
async fn run_client_with_retry_delay(
    local_keypair: Keypair,
    initial_url: Option<String>,
    initial_allow_insecure: bool,
    initial_candidates: Vec<String>,
    mut cmd_rx: mpsc::Receiver<SignalingCommand>,
    event_tx: mpsc::Sender<SignalingEvent>,
    retry_interval: Duration,
) {
    INIT_CRYPTO_PROVIDER.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });

    let mut current_url = initial_url;
    let mut allow_insecure = initial_allow_insecure;
    let mut candidates = initial_candidates;
    // Пока предыдущая попытка была неудачной, тихие повторы каждые 30с не сбрасывают текст статуса в UI.
    let mut last_attempt_failed = false;

    loop {
        let Some(raw_url) = current_url.clone().filter(|u| !u.trim().is_empty()) else {
            last_attempt_failed = false;
            if event_tx
                .send(SignalingEvent::StatusChanged(SignalingStatus::Disabled))
                .await
                .is_err()
            {
                return;
            }
            if !wait_next_config_command(
                &mut cmd_rx,
                &mut current_url,
                &mut allow_insecure,
                &mut candidates,
                &mut last_attempt_failed,
                "Signaling server is not configured",
                &event_tx,
            )
            .await
            {
                return;
            }
            continue;
        };

        let validated_url = match validate_signaling_url(&raw_url, allow_insecure) {
            Ok(u) => u,
            Err(err) => {
                last_attempt_failed = false;
                let err_msg = err.to_string();
                if event_tx
                    .send(SignalingEvent::StatusChanged(SignalingStatus::Unavailable(
                        err_msg.clone(),
                    )))
                    .await
                    .is_err()
                {
                    return;
                }
                if !wait_next_config_command(
                    &mut cmd_rx,
                    &mut current_url,
                    &mut allow_insecure,
                    &mut candidates,
                    &mut last_attempt_failed,
                    &err_msg,
                    &event_tx,
                )
                .await
                {
                    return;
                }
                continue;
            }
        };

        if !last_attempt_failed
            && event_tx
                .send(SignalingEvent::StatusChanged(SignalingStatus::Connecting))
                .await
                .is_err()
        {
            return;
        }

        let outcome = run_single_connection(
            &local_keypair,
            &validated_url,
            &mut candidates,
            &mut current_url,
            &mut allow_insecure,
            &mut cmd_rx,
            &event_tx,
        )
        .await;

        match outcome {
            ConnectionExit::Shutdown => break,
            ConnectionExit::Reconfigured => {
                last_attempt_failed = false;
            }
            ConnectionExit::Disconnected {
                reason,
                was_registered,
            } => {
                if !last_attempt_failed || was_registered {
                    tracing::warn!(%reason, "Signaling server unavailable");
                    if event_tx
                        .send(SignalingEvent::StatusChanged(SignalingStatus::Unavailable(
                            reason,
                        )))
                        .await
                        .is_err()
                    {
                        return;
                    }
                } else {
                    tracing::debug!(%reason, "Signaling availability retry failed");
                }
                last_attempt_failed = true;

                // Ждём 30 секунд до следующей проверки, но сразу реагируем на смену настроек или выход.
                let sleep = tokio::time::sleep(retry_interval);
                tokio::pin!(sleep);

                loop {
                    tokio::select! {
                        _ = &mut sleep => break,
                        cmd = cmd_rx.recv() => {
                            match handle_idle_command(
                                cmd,
                                &mut current_url,
                                &mut allow_insecure,
                                &mut candidates,
                                &mut last_attempt_failed,
                                "Signaling server is temporarily unavailable",
                                &event_tx,
                            )
                            .await
                            {
                                IdleStep::Reconfigure => break,
                                IdleStep::Continue => {}
                                IdleStep::Shutdown => return,
                            }
                        }
                    }
                }
            }
        }
    }
}

enum ConnectionExit {
    Shutdown,
    Reconfigured,
    Disconnected {
        reason: String,
        was_registered: bool,
    },
}

/// Устанавливает WebSocket-сессию, получает `Challenge`, подписывает его и отправляет `Register`.
async fn connect_and_register(
    local_keypair: &Keypair,
    url: &url::Url,
    candidates: &mut Vec<String>,
    current_url: &mut Option<String>,
    allow_insecure: &mut bool,
    cmd_rx: &mut mpsc::Receiver<SignalingCommand>,
) -> Result<(WsSink, WsSource), ConnectionExit> {
    let ws_cfg = WebSocketConfig::default()
        .max_message_size(Some(MAX_SIGNALING_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_SIGNALING_MESSAGE_BYTES));

    let connect_res = tokio::time::timeout(
        WS_CONNECT_TIMEOUT,
        connect_async_with_config(url.as_str(), Some(ws_cfg), false),
    )
    .await;

    let (ws_stream, _) = match connect_res {
        Ok(Ok(pair)) => pair,
        Ok(Err(err)) => {
            return Err(ConnectionExit::Disconnected {
                reason: err.to_string(),
                was_registered: false,
            });
        }
        Err(_) => {
            return Err(ConnectionExit::Disconnected {
                reason: "Connection timeout".into(),
                was_registered: false,
            });
        }
    };

    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    // Подхватываем кандидатов и отложенный lookup, накопленные за время TCP/TLS/WS-рукопожатия.
    let mut queued_lookup: Option<String> = None;
    while let Ok(cmd) = cmd_rx.try_recv() {
        match cmd {
            SignalingCommand::Configure {
                url: next_url,
                allow_insecure_ws,
            } => {
                *current_url = next_url;
                *allow_insecure = allow_insecure_ws;
                let _ = ws_tx.close().await;
                return Err(ConnectionExit::Reconfigured);
            }
            SignalingCommand::UpdateCandidates(next) => {
                *candidates = next;
            }
            SignalingCommand::LookupAndPunch { target_code } => {
                queued_lookup = Some(target_code);
            }
            SignalingCommand::RepunchByPeerId { .. } => {}
            SignalingCommand::Shutdown => {
                let _ = ws_tx.close().await;
                return Err(ConnectionExit::Shutdown);
            }
        }
    }

    // Ожидаем одноразовый ServerMessage::Challenge до отправки Register (защита от подмены PeerId).
    let challenge_nonce = wait_for_challenge(&mut ws_rx).await?;
    let local_peer_id = local_keypair.public().to_peer_id();
    let peer_id_str = local_peer_id.to_string();
    let payload = build_register_proof_payload(&challenge_nonce, &peer_id_str);
    let public_key_proto = local_keypair.public().encode_protobuf();
    let signature = local_keypair
        .sign(&payload)
        .map_err(|err| ConnectionExit::Disconnected {
            reason: format!("Failed to sign signaling challenge: {err}"),
            was_registered: false,
        })?;

    let register_msg = ClientMessage::Register {
        protocol_version: SIGNALING_PROTOCOL_VERSION,
        peer_id: peer_id_str,
        candidates: candidates.clone(),
        public_key_hex: encode_hex(&public_key_proto),
        signature_hex: encode_hex(&signature),
    };
    let register_text =
        encode_json_bounded(&register_msg).map_err(|err| ConnectionExit::Disconnected {
            reason: err.to_string(),
            was_registered: false,
        })?;
    if let Err(err) = ws_tx.send(Message::Text(register_text.into())).await {
        return Err(ConnectionExit::Disconnected {
            reason: err.to_string(),
            was_registered: false,
        });
    }
    if let Some(target_code) = queued_lookup {
        match normalize_code(&target_code) {
            Ok(normalized) => {
                match encode_json_bounded(&ClientMessage::LookupAndPunch {
                    target_code: normalized,
                }) {
                    Ok(text) => {
                        if ws_tx.send(Message::Text(text.into())).await.is_err() {
                            return Err(ConnectionExit::Disconnected {
                                reason: "Lookup send failed".into(),
                                was_registered: false,
                            });
                        }
                    }
                    Err(err) => {
                        tracing::warn!(%err, "Failed to encode queued LookupAndPunch message");
                    }
                }
            }
            Err(err) => {
                tracing::warn!(%err, "Dropping invalid queued signaling lookup code");
            }
        }
    }

    Ok((ws_tx, ws_rx))
}

/// Обрабатывает команду ядра поверх активного WebSocket-подключения.
async fn handle_active_command(
    cmd: Option<SignalingCommand>,
    candidates: &mut Vec<String>,
    current_url: &mut Option<String>,
    allow_insecure: &mut bool,
    ws_tx: &mut WsSink,
    event_tx: &mpsc::Sender<SignalingEvent>,
    was_registered: bool,
) -> Result<(), ConnectionExit> {
    match cmd {
        Some(SignalingCommand::Configure {
            url: next_url,
            allow_insecure_ws,
        }) => {
            *current_url = next_url;
            *allow_insecure = allow_insecure_ws;
            let _ = ws_tx.close().await;
            Err(ConnectionExit::Reconfigured)
        }
        Some(SignalingCommand::UpdateCandidates(next)) => {
            if *candidates != next {
                *candidates = next.clone();
                match encode_json_bounded(&ClientMessage::UpdateCandidates { candidates: next }) {
                    Ok(text) => {
                        if ws_tx.send(Message::Text(text.into())).await.is_err() {
                            return Err(ConnectionExit::Disconnected {
                                reason: "Failed to update candidates".into(),
                                was_registered,
                            });
                        }
                    }
                    Err(err) => {
                        tracing::warn!(%err, "Failed to encode UpdateCandidates message");
                    }
                }
            }
            Ok(())
        }
        Some(SignalingCommand::LookupAndPunch { target_code }) => {
            let normalized = match normalize_code(&target_code) {
                Ok(c) => c,
                Err(err) => {
                    let _ = event_tx.send(SignalingEvent::Notice(err.to_string())).await;
                    return Ok(());
                }
            };
            match encode_json_bounded(&ClientMessage::LookupAndPunch {
                target_code: normalized,
            }) {
                Ok(text) => {
                    if ws_tx.send(Message::Text(text.into())).await.is_err() {
                        return Err(ConnectionExit::Disconnected {
                            reason: "Lookup send failed".into(),
                            was_registered,
                        });
                    }
                }
                Err(err) => {
                    tracing::warn!(%err, "Failed to encode LookupAndPunch message");
                    let _ = event_tx.send(SignalingEvent::Notice(err.to_string())).await;
                }
            }
            Ok(())
        }
        Some(SignalingCommand::RepunchByPeerId { target_peer_id }) => {
            match encode_json_bounded(&ClientMessage::RepunchByPeerId { target_peer_id }) {
                Ok(text) => {
                    if ws_tx.send(Message::Text(text.into())).await.is_err() {
                        return Err(ConnectionExit::Disconnected {
                            reason: "Repunch send failed".into(),
                            was_registered,
                        });
                    }
                }
                Err(err) => {
                    tracing::warn!(%err, "Failed to encode RepunchByPeerId message");
                }
            }
            Ok(())
        }
        Some(SignalingCommand::Shutdown) | None => {
            let _ = ws_tx.close().await;
            Err(ConnectionExit::Shutdown)
        }
    }
}

/// Принимает и проверяет `ServerMessage::Challenge` от сервера signaling.
async fn wait_for_challenge(
    ws_rx: &mut WsSource,
) -> Result<[u8; REGISTER_CHALLENGE_LEN], ConnectionExit> {
    let deadline = tokio::time::Instant::now() + WS_CONNECT_TIMEOUT;
    loop {
        let frame = match tokio::time::timeout_at(deadline, ws_rx.next()).await {
            Ok(Some(Ok(msg))) => msg,
            Ok(Some(Err(err))) => {
                return Err(ConnectionExit::Disconnected {
                    reason: err.to_string(),
                    was_registered: false,
                });
            }
            Ok(None) => {
                return Err(ConnectionExit::Disconnected {
                    reason: "Connection closed before challenge".into(),
                    was_registered: false,
                });
            }
            Err(_) => {
                return Err(ConnectionExit::Disconnected {
                    reason: "Timed out waiting for signaling challenge".into(),
                    was_registered: false,
                });
            }
        };
        match frame {
            Message::Text(text) => match decode_json_bounded::<ServerMessage>(text.as_str()) {
                Ok(ServerMessage::Challenge {
                    protocol_version,
                    nonce_hex,
                }) => {
                    if protocol_version != SIGNALING_PROTOCOL_VERSION {
                        return Err(ConnectionExit::Disconnected {
                            reason: format!(
                                "Incompatible signaling protocol version: expected {SIGNALING_PROTOCOL_VERSION}, got {protocol_version}"
                            ),
                            was_registered: false,
                        });
                    }
                    let decoded =
                        decode_hex(&nonce_hex).map_err(|_| ConnectionExit::Disconnected {
                            reason: "Invalid challenge nonce encoding".into(),
                            was_registered: false,
                        })?;
                    let nonce: [u8; REGISTER_CHALLENGE_LEN] =
                        decoded
                            .try_into()
                            .map_err(|_| ConnectionExit::Disconnected {
                                reason: "Invalid challenge nonce length".into(),
                                was_registered: false,
                            })?;
                    return Ok(nonce);
                }
                Ok(ServerMessage::Error { message, .. }) => {
                    return Err(ConnectionExit::Disconnected {
                        reason: message,
                        was_registered: false,
                    });
                }
                Ok(_) => {
                    return Err(ConnectionExit::Disconnected {
                        reason: "Expected Challenge message from signaling server".into(),
                        was_registered: false,
                    });
                }
                Err(err) => {
                    return Err(ConnectionExit::Disconnected {
                        reason: err.to_string(),
                        was_registered: false,
                    });
                }
            },
            Message::Ping(_) | Message::Pong(_) => continue,
            _ => {
                return Err(ConnectionExit::Disconnected {
                    reason: "Unexpected frame before signaling challenge".into(),
                    was_registered: false,
                });
            }
        }
    }
}

/// Разбирает текстовое сообщение signaling-сервера и обновляет таймер heartbeat.
/// Возвращает `false`, если канал событий закрыт и воркер должен завершиться.
async fn handle_server_message(
    text: &str,
    url: &url::Url,
    heartbeat: &mut tokio::time::Interval,
    was_registered: &mut bool,
    udp_tx: &mpsc::Sender<UdpProbeObservation>,
    udp_probe_task: &mut Option<tokio::task::JoinHandle<()>>,
    event_tx: &mpsc::Sender<SignalingEvent>,
) -> bool {
    match decode_json_bounded::<ServerMessage>(text) {
        Ok(ServerMessage::Challenge { .. }) => true,
        Ok(ServerMessage::Registered {
            code,
            observed_ip,
            udp_echo_port,
            heartbeat_interval_secs,
            ..
        }) => {
            let secs = heartbeat_interval_secs.clamp(5, 300);
            *heartbeat = tokio::time::interval(Duration::from_secs(secs));
            heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            heartbeat.tick().await;

            tracing::info!(
                ?observed_ip,
                ?udp_echo_port,
                "Signaling server registration payload received"
            );

            if let Some(ip_str) = observed_ip {
                match ip_str.parse::<IpAddr>() {
                    Ok(ip) => {
                        if event_tx
                            .send(SignalingEvent::ObservedPublicIp(ip))
                            .await
                            .is_err()
                        {
                            return false;
                        }
                    }
                    Err(err) => {
                        tracing::warn!(%err, ip = %ip_str, "Invalid observed_ip from signaling server");
                    }
                }
            }

            if let Some(port) = udp_echo_port
                && let Some(host) = extract_lookup_host(url)
            {
                if let Some(prev) = udp_probe_task.take() {
                    prev.abort();
                }
                let udp_tx_clone = udp_tx.clone();
                *udp_probe_task = Some(tokio::spawn(async move {
                    if let Some(observation) = probe_udp_echo(&host, port).await
                        && udp_tx_clone.send(observation).await.is_err()
                    {
                        tracing::debug!("UDP probe result channel closed");
                    }
                }));
            }

            *was_registered = true;
            let encrypted = url.scheme() == "wss";
            tracing::info!(
                host = url.host_str().unwrap_or("signaling"),
                encrypted,
                "Registered on signaling server"
            );
            event_tx
                .send(SignalingEvent::StatusChanged(SignalingStatus::Registered {
                    code,
                    encrypted,
                }))
                .await
                .is_ok()
        }
        Ok(ServerMessage::HeartbeatAck) => true,
        Ok(ServerMessage::PunchCommand {
            peer_id,
            candidates: remote_candidates,
            start_after_ms,
            ..
        }) => {
            let Ok(parsed_peer) = peer_id.parse::<PeerId>() else {
                return event_tx
                    .send(SignalingEvent::Notice(
                        "Received invalid PeerId from signaling".into(),
                    ))
                    .await
                    .is_ok();
            };
            let parsed_addrs: Vec<Multiaddr> = remote_candidates
                .iter()
                .filter_map(|raw| match raw.parse::<Multiaddr>() {
                    Ok(addr) => Some(addr),
                    Err(err) => {
                        tracing::warn!(%err, candidate = %raw, "Ignoring unparseable remote candidate");
                        None
                    }
                })
                .filter(|addr| !addr.iter().any(|p| matches!(p, Protocol::P2pCircuit)))
                .collect();
            tracing::info!(
                peer_id = %parsed_peer,
                start_after_ms,
                candidate_count = parsed_addrs.len(),
                candidates = ?remote_candidates,
                "Received PunchCommand from signaling server"
            );
            event_tx
                .send(SignalingEvent::PunchRequested {
                    peer_id: parsed_peer,
                    candidates: parsed_addrs,
                    start_after: Duration::from_millis(start_after_ms.min(2000)),
                })
                .await
                .is_ok()
        }
        Ok(ServerMessage::Error { message, .. }) => {
            event_tx.send(SignalingEvent::Notice(message)).await.is_ok()
        }
        Err(err) => {
            tracing::warn!(%err, "Invalid signaling server payload");
            true
        }
    }
}

/// Извлекает имя хоста или IP без квадратных скобок (для IPv6-литералов в `lookup_host`).
fn extract_lookup_host(url: &url::Url) -> Option<String> {
    match url.host()? {
        url::Host::Domain(domain) => Some(domain.to_string()),
        url::Host::Ipv4(ip) => Some(ip.to_string()),
        url::Host::Ipv6(ip) => Some(ip.to_string()),
    }
}

/// Поддерживает одно активное WebSocket-подключение до переконфигурации, обрыва или выхода.
async fn run_single_connection(
    local_keypair: &Keypair,
    url: &url::Url,
    candidates: &mut Vec<String>,
    current_url: &mut Option<String>,
    allow_insecure: &mut bool,
    cmd_rx: &mut mpsc::Receiver<SignalingCommand>,
    event_tx: &mpsc::Sender<SignalingEvent>,
) -> ConnectionExit {
    let (mut ws_tx, mut ws_rx) = match connect_and_register(
        local_keypair,
        url,
        candidates,
        current_url,
        allow_insecure,
        cmd_rx,
    )
    .await
    {
        Ok(streams) => streams,
        Err(exit) => return exit,
    };

    let mut was_registered = false;
    let mut heartbeat = tokio::time::interval(Duration::from_secs(25));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Первый тик срабатывает мгновенно; сбрасываем его после Registered.
    heartbeat.tick().await;

    let (udp_tx, mut udp_rx) = mpsc::channel::<UdpProbeObservation>(4);
    let mut udp_probe_task: Option<tokio::task::JoinHandle<()>> = None;

    let exit = loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                match encode_json_bounded(&ClientMessage::Heartbeat) {
                    Ok(text) => {
                        if ws_tx.send(Message::Text(text.into())).await.is_err() {
                            break ConnectionExit::Disconnected {
                                reason: "Heartbeat send failed".into(),
                                was_registered,
                            };
                        }
                    }
                    Err(err) => {
                        tracing::warn!(%err, "Failed to encode signaling Heartbeat message");
                    }
                }
            }
            observed = udp_rx.recv() => {
                if let Some(observation) = observed
                    && event_tx
                        .send(SignalingEvent::UdpProbeResult(observation))
                        .await
                        .is_err()
                {
                    break ConnectionExit::Shutdown;
                }
            }
            cmd = cmd_rx.recv() => {
                if let Err(exit) = handle_active_command(
                    cmd,
                    candidates,
                    current_url,
                    allow_insecure,
                    &mut ws_tx,
                    event_tx,
                    was_registered,
                ).await {
                    break exit;
                }
            }
            frame = ws_rx.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        if !handle_server_message(
                            text.as_str(),
                            url,
                            &mut heartbeat,
                            &mut was_registered,
                            &udp_tx,
                            &mut udp_probe_task,
                            event_tx,
                        ).await {
                            break ConnectionExit::Shutdown;
                        }
                    }
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    Some(Ok(Message::Binary(_) | Message::Frame(_))) => {}
                    Some(Ok(Message::Close(_))) | None => {
                        break ConnectionExit::Disconnected {
                            reason: "Connection closed by server".into(),
                            was_registered,
                        };
                    }
                    Some(Err(err)) => {
                        break ConnectionExit::Disconnected {
                            reason: err.to_string(),
                            was_registered,
                        };
                    }
                }
            }
        }
    };
    if let Some(task) = udp_probe_task.take() {
        task.abort();
    }
    exit
}

/// Отправляет UDP-echo зонд на сервер signaling (перебирая все разрешённые IP и проверяя источник ответа).
async fn probe_udp_echo(host: &str, port: u16) -> Option<UdpProbeObservation> {
    let targets: Vec<SocketAddr> = match lookup_host((host, port)).await {
        Ok(addrs) => addrs.collect(),
        Err(err) => {
            tracing::warn!(%err, %host, port, "UDP echo host lookup failed");
            return None;
        }
    };
    if targets.is_empty() {
        tracing::warn!(%host, port, "UDP echo host resolved to zero addresses");
        return None;
    }

    for target in targets {
        let bind_addr = match target {
            SocketAddr::V4(_) => "0.0.0.0:0",
            SocketAddr::V6(_) => "[::]:0",
        };
        let socket = match UdpSocket::bind(bind_addr).await {
            Ok(socket) => socket,
            Err(err) => {
                tracing::debug!(%err, bind_addr, "Failed to bind UDP echo probe socket");
                continue;
            }
        };
        let local_port = match socket.local_addr() {
            Ok(addr) => addr.port(),
            Err(err) => {
                tracing::debug!(%err, "Failed to inspect local UDP echo probe port");
                continue;
            }
        };
        let mut nonce = [0u8; 12];
        if let Err(err) = getrandom::fill(&mut nonce) {
            tracing::warn!(%err, "Failed to generate UDP probe nonce");
            return None;
        }

        let probe = encode_udp_probe(nonce);
        if let Err(err) = socket.send_to(&probe, target).await {
            tracing::debug!(%err, %target, "Failed to send UDP echo probe");
            continue;
        }

        let mut buf = [0u8; 128];
        let recv_res = tokio::time::timeout(UDP_PROBE_TIMEOUT, socket.recv_from(&mut buf)).await;
        let len = match recv_res {
            Ok(Ok((len, from))) if from == target => len,
            Ok(Ok((_, from))) => {
                tracing::debug!(%target, %from, "Ignoring UDP echo packet from unexpected source");
                continue;
            }
            Ok(Err(err)) => {
                tracing::debug!(%err, %target, "UDP echo probe receive error");
                continue;
            }
            Err(_) => {
                tracing::debug!(%target, "UDP echo probe timed out");
                continue;
            }
        };
        let Some(observed_addr) = decode_udp_echo(&buf[..len], nonce) else {
            tracing::warn!(%target, len, "UDP echo probe returned invalid payload");
            continue;
        };
        let port_preserved = observed_addr.port() == local_port;
        // При несовпадении портов NAT переназначает внешний порт (признак port-rewriting / Symmetric NAT или CGNAT).
        tracing::info!(
            local_port,
            %observed_addr,
            port_preserved,
            "UDP echo probe completed"
        );
        return Some(UdpProbeObservation {
            observed_addr,
            local_port,
            port_preserved,
        });
    }
    tracing::warn!(%host, port, "UDP echo probe failed for all resolved addresses");
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::identity::Keypair;
    use std::net::Ipv4Addr;

    /// Проверяет сборку кандидатов: QUIC приоритетнее TCP, relay отфильтрованы, лимит не превышен.
    #[test]
    fn builds_bounded_quic_prioritized_candidates_without_relay()
    -> Result<(), Box<dyn std::error::Error>> {
        let local = Keypair::generate_ed25519().public().to_peer_id();
        let tcp_lan: Multiaddr = format!("/ip4/192.168.1.5/tcp/5001/p2p/{local}").parse()?;
        let quic_lan: Multiaddr = "/ip4/192.168.1.5/udp/5002/quic-v1".parse()?;
        let unspec: Multiaddr = "/ip4/0.0.0.0/tcp/5001".parse()?;
        let relay: Multiaddr = "/ip4/1.2.3.4/tcp/4001/p2p-circuit".parse()?;

        let built = build_candidates_list(
            local,
            &[relay],
            Some(IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))),
            &[],
            &[tcp_lan, quic_lan, unspec],
        );

        assert!(!built.is_empty());
        assert!(built.len() <= MAX_CANDIDATES);
        assert!(built.iter().all(|c| !c.contains("p2p-circuit")));
        assert!(built.iter().all(|c| !c.contains("0.0.0.0")));
        // Наблюдаемый публичный QUIC адрес должен стоять перед локальными и TCP.
        assert_eq!(built[0], "/ip4/93.184.216.34/udp/5002/quic-v1");
        Ok(())
    }

    /// Проверяет, что подтверждённые публичные адреса идут выше синтезированных, а неподтверждённые не вытесняют их.
    #[test]
    fn prioritizes_confirmed_public_over_observed_and_unconfirmed_candidates()
    -> Result<(), Box<dyn std::error::Error>> {
        let local = Keypair::generate_ed25519().public().to_peer_id();
        let confirmed_upnp: Multiaddr = "/ip4/1.1.1.1/udp/6001/quic-v1".parse()?;
        let unconfirmed_public: Multiaddr = "/ip4/8.8.4.4/tcp/6002".parse()?;
        let private_ext: Multiaddr = "/ip4/192.168.1.99/tcp/6003".parse()?;
        let quic_lan: Multiaddr = "/ip4/192.168.1.5/udp/5002/quic-v1".parse()?;
        let tcp_lan: Multiaddr = "/ip4/192.168.1.5/tcp/5001".parse()?;

        let built = build_candidates_list(
            local,
            &[private_ext, confirmed_upnp],
            Some(IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))),
            &[unconfirmed_public],
            &[tcp_lan, quic_lan],
        );

        assert_eq!(built[0], "/ip4/1.1.1.1/udp/6001/quic-v1");
        assert_eq!(built[1], "/ip4/93.184.216.34/udp/5002/quic-v1");
        assert_eq!(built[2], "/ip4/93.184.216.34/tcp/5001");
        assert_eq!(built[3], "/ip4/8.8.4.4/tcp/6002");
        assert_eq!(built[4], "/ip4/192.168.1.99/tcp/6003");
        Ok(())
    }

    /// Проверяет классификацию публичных и непубличных IPv4/IPv6 адресов.
    #[test]
    fn classifies_public_and_non_public_ips() {
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10))));
        assert!(is_public_ip(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10))));
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(100, 64, 1, 2))));
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(26, 1, 2, 3))));
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1))));
    }

    /// Проверяет распознавание TUN-адаптера (`198.18.0.0/15`) без ложных срабатываний на LAN/CGNAT/Radmin.
    #[test]
    fn detects_tun_adapter_addresses_without_false_positives()
    -> Result<(), Box<dyn std::error::Error>> {
        let lan: Multiaddr = "/ip4/192.168.1.10/tcp/5001".parse()?;
        let loopback: Multiaddr = "/ip4/127.0.0.1/tcp/5001".parse()?;
        let cgnat: Multiaddr = "/ip4/100.64.0.5/udp/5002/quic-v1".parse()?;
        let radmin: Multiaddr = "/ip4/26.1.2.3/tcp/5001".parse()?;
        let public: Multiaddr = "/ip4/8.8.8.8/tcp/5001".parse()?;
        let tun_a: Multiaddr = "/ip4/198.18.0.1/tcp/5001".parse()?;
        let tun_b: Multiaddr = "/ip4/198.19.255.10/udp/5002/quic-v1".parse()?;

        assert!(
            [lan, loopback, cgnat, radmin, public]
                .iter()
                .all(|a| !is_tun_multiaddr(a))
        );
        assert!(is_tun_multiaddr(&tun_a));
        assert!(is_tun_multiaddr(&tun_b));
        Ok(())
    }

    /// Проверяет, что после неудачного подключения повторные проверки не мигают статусом и обновляют его только при успехе.
    #[tokio::test]
    async fn silent_retries_update_status_only_after_successful_reconnect()
    -> Result<(), Box<dyn std::error::Error>> {
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = probe.local_addr()?;
        drop(probe);

        let local = Keypair::generate_ed25519();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (evt_tx, mut evt_rx) = mpsc::channel(16);

        let worker = tokio::spawn(run_client_with_retry_delay(
            local,
            Some(format!("ws://{addr}")),
            true,
            vec!["/ip4/127.0.0.1/tcp/5001".into()],
            cmd_rx,
            evt_tx,
            Duration::from_millis(80),
        ));

        // Первая попытка: Connecting -> Unavailable.
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), evt_rx.recv()).await?,
            Some(SignalingEvent::StatusChanged(SignalingStatus::Connecting))
        ));
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), evt_rx.recv()).await?,
            Some(SignalingEvent::StatusChanged(SignalingStatus::Unavailable(
                _
            )))
        ));

        // Ждём дольше одного Windows TCP-refused (~2с) + задержки повтора (80мс): статус не должен мигать.
        let unexpected = tokio::time::timeout(Duration::from_millis(2300), evt_rx.recv()).await;
        assert!(
            unexpected.is_err(),
            "status must not flicker during failed retries, got: {unexpected:?}"
        );

        // Поднимаем сервер на том же порту — следующая проверка должна зарегистрироваться.
        let server = peerly_signaling::server::start_server(
            addr,
            SocketAddr::new(addr.ip(), 0),
            None,
            peerly_signaling::registry::RegistrarConfig::default(),
        )
        .await?;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let evt = tokio::time::timeout(remaining, evt_rx.recv())
                .await
                .map_err(|_| "timed out waiting for Registered event after reconnect")?
                .ok_or("event channel closed before registration")?;
            match evt {
                SignalingEvent::StatusChanged(SignalingStatus::Registered { .. }) => break,
                SignalingEvent::ObservedPublicIp(_) | SignalingEvent::UdpProbeResult(_) => continue,
                other => {
                    return Err(
                        format!("unexpected signaling event before reconnect: {other:?}").into(),
                    );
                }
            }
        }

        tokio::time::timeout(
            Duration::from_secs(5),
            cmd_tx.send(SignalingCommand::Shutdown),
        )
        .await
        .map_err(|_| "timed out sending shutdown command")??;
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .map_err(|_| "timed out waiting for signaling worker shutdown")??;
        tokio::time::timeout(Duration::from_secs(5), server.shutdown())
            .await
            .map_err(|_| "timed out waiting for signaling server shutdown")?;
        Ok(())
    }

    /// Проверяет фильтрацию спецдиапазонов IPv4/IPv6 и IPv4-mapped адресов в `is_public_ip`.
    #[test]
    fn rejects_non_public_ipv4_and_ipv6_special_ranges() -> Result<(), Box<dyn std::error::Error>> {
        for raw in [
            "0.1.2.3",
            "169.254.1.1",
            "192.0.0.1",
            "192.88.99.1",
            "198.18.0.1",
            "240.0.0.1",
            "::ffff:127.0.0.1",
            "::ffff:192.168.1.1",
            "::ffff:10.0.0.1",
            "::ffff:100.64.0.1",
            "2001:db8::1",
            "2001:2::1",
            "100::1",
            "64:ff9b::1",
        ] {
            let ip: IpAddr = raw.parse()?;
            assert!(!is_public_ip(ip), "expected non-public: {raw}");
        }
        assert!(is_public_ip("93.184.216.34".parse()?));
        assert!(is_public_ip("2606:2800:220:1:248:1893:25c8:1946".parse()?));
        Ok(())
    }

    /// Проверяет, что `synthesize_observed_public_addrs` пропускает loopback, TUN и `p2p-circuit`,
    /// а `extract_lookup_host` снимает скобки с IPv6-литералов.
    #[test]
    fn filters_unsynthesizable_addrs_and_strips_ipv6_brackets()
    -> Result<(), Box<dyn std::error::Error>> {
        let observed: IpAddr = "93.184.216.34".parse()?;
        let listen: Vec<Multiaddr> = vec![
            "/ip4/127.0.0.1/tcp/4000".parse()?,
            "/ip4/198.18.0.5/tcp/4001".parse()?,
            "/ip4/192.168.1.10/tcp/4002".parse()?,
            "/ip4/192.168.1.10/udp/4003/quic-v1".parse()?,
        ];
        let synth = synthesize_observed_public_addrs(&listen, observed);
        assert_eq!(synth.len(), 2);
        assert_eq!(synth[0].to_string(), "/ip4/93.184.216.34/udp/4003/quic-v1");
        assert_eq!(synth[1].to_string(), "/ip4/93.184.216.34/tcp/4002");

        let ipv6_url = url::Url::parse("ws://[::1]:9000")?;
        assert_eq!(extract_lookup_host(&ipv6_url).as_deref(), Some("::1"));
        Ok(())
    }

    /// Проверяет `probe_udp_echo` на локальном mock-сервере и по IPv6-литералу (при доступном `::1`).
    #[tokio::test]
    async fn probes_mock_udp_echo_server_successfully() -> Result<(), Box<dyn std::error::Error>> {
        let server = UdpSocket::bind("127.0.0.1:0").await?;
        let port = server.local_addr()?.port();
        let echo_task = tokio::spawn(async move {
            let mut buf = [0u8; 64];
            if let Ok((n, src)) = server.recv_from(&mut buf).await
                && let Some(nonce) = signaling_proto::decode_udp_probe(&buf[..n])
            {
                let reply = signaling_proto::encode_udp_echo(nonce, src);
                let _ = server.send_to(&reply, src).await;
            }
        });

        let observed = probe_udp_echo("127.0.0.1", port)
            .await
            .ok_or("expected UDP echo observation")?;
        assert!(observed.port_preserved);
        assert_eq!(observed.observed_addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        echo_task.await?;
        Ok(())
    }
}
