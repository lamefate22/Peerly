//! WebSocket-сервер и UDP-echo обработчик для signaling-регистратора Peerly.

use crate::registry::{Registrar, RegistrarConfig, RegistrationRequest};
use futures::{SinkExt, StreamExt};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use signaling_proto::{
    ClientMessage, MAX_SIGNALING_MESSAGE_BYTES, ServerMessage, SignalingErrorCode,
    decode_json_bounded, decode_udp_probe, encode_json_bounded, encode_udp_echo,
};
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot, watch};
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::{
        Message,
        handshake::server::{Request as HandshakeRequest, Response as HandshakeResponse},
        protocol::WebSocketConfig,
    },
};

/// Максимальное число одновременных TCP-подключений к серверу signaling.
const MAX_CONCURRENT_CONNECTIONS: usize = 1024;
/// Максимальное число одновременных WebSocket-подключений с одного `IpAddr`.
const MAX_CONNECTIONS_PER_IP: usize = 16;
/// Окно ограничения частоты ответов UDP-эхо зонда на один IP.
const UDP_ECHO_WINDOW: Duration = Duration::from_secs(10);
/// Максимальное число UDP-эхо ответов на один IP за `UDP_ECHO_WINDOW`.
const MAX_UDP_ECHO_PER_WINDOW: u32 = 10;
/// Максимальный размер таблицы лимитов UDP-эхо в памяти.
const MAX_UDP_RATE_ENTRIES: usize = 10_000;
/// Таймаут TLS- и WebSocket-рукопожатия для защиты от Slowloris.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Запас сверх TTL регистрации до закрытия неактивного WebSocket-соединения.
const WS_IDLE_TIMEOUT_MARGIN: Duration = Duration::from_secs(30);

/// Счётчик активных подключений с разбивкой по IP с RAII-освобождением.
#[derive(Default)]
struct IpConnectionTracker {
    counts: StdMutex<HashMap<IpAddr, usize>>,
}

impl IpConnectionTracker {
    fn try_acquire(self: &Arc<Self>, ip: IpAddr) -> Option<IpConnectionGuard> {
        let mut guard = self
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let count = guard.entry(ip).or_insert(0);
        if *count >= MAX_CONNECTIONS_PER_IP {
            return None;
        }
        *count += 1;
        Some(IpConnectionGuard {
            tracker: Arc::clone(self),
            ip,
        })
    }
}

struct IpConnectionGuard {
    tracker: Arc<IpConnectionTracker>,
    ip: IpAddr,
}

impl Drop for IpConnectionGuard {
    fn drop(&mut self) {
        let mut guard = self
            .tracker
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = guard.get_mut(&self.ip) {
            if *count <= 1 {
                guard.remove(&self.ip);
            } else {
                *count -= 1;
            }
        }
    }
}

/// Опции запуска WebSocket-сервера signaling.
#[derive(Debug, Clone, Copy, Default)]
pub struct ServerOptions<'a> {
    /// Пути к TLS-сертификату и приватному ключу (PEM), если терминация TLS локальная.
    pub tls_paths: Option<(&'a Path, &'a Path)>,
    /// Доверять заголовкам `X-Forwarded-For` / `Forwarded` от локального reverse proxy.
    pub trust_proxy: bool,
}

/// Ошибки запуска и обслуживания signaling-сервера.
#[derive(Debug, Error)]
pub enum ServerError {
    #[error("Failed to bind TCP listener on {addr}: {source}.")]
    BindTcp {
        addr: SocketAddr,
        #[source]
        source: io::Error,
    },
    #[error("Failed to bind UDP echo socket on {addr}: {source}.")]
    BindUdp {
        addr: SocketAddr,
        #[source]
        source: io::Error,
    },
    #[error("Failed to load TLS certificate {}: {reason}.", .path.display())]
    LoadTlsCert {
        path: std::path::PathBuf,
        reason: String,
    },
    #[error("Failed to load TLS private key {}: {reason}.", .path.display())]
    LoadTlsKey {
        path: std::path::PathBuf,
        reason: String,
    },
    #[error("Invalid TLS server configuration: {0}.")]
    BuildTls(String),
}

/// Запущенный экземпляр сервера (используется для управления остановкой и в тестах).
pub struct RunningServer {
    pub ws_addr: SocketAddr,
    pub udp_addr: SocketAddr,
    shutdown: watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl RunningServer {
    /// Запрашивает корректную остановку сервера и дожидается завершения фоновых задач.
    pub async fn shutdown(self) {
        let _ = self.shutdown.send(true);
        for task in self.tasks {
            if let Err(err) = task.await {
                tracing::debug!(%err, "Server background task joined with error");
            }
        }
    }
}

/// Запускает WebSocket-регистратор и UDP-echo сокет со стандартными параметрами.
pub async fn start_server(
    ws_bind: SocketAddr,
    udp_bind: SocketAddr,
    tls_paths: Option<(&Path, &Path)>,
    registrar_cfg: RegistrarConfig,
) -> Result<RunningServer, ServerError> {
    start_server_with_options(
        ws_bind,
        udp_bind,
        ServerOptions {
            tls_paths,
            trust_proxy: false,
        },
        registrar_cfg,
    )
    .await
}

/// Запускает WebSocket-регистратор и UDP-echo сокет с расширенными опциями, возвращая фактические адреса.
pub async fn start_server_with_options(
    ws_bind: SocketAddr,
    udp_bind: SocketAddr,
    options: ServerOptions<'_>,
    mut registrar_cfg: RegistrarConfig,
) -> Result<RunningServer, ServerError> {
    let tcp_listener = TcpListener::bind(ws_bind)
        .await
        .map_err(|source| ServerError::BindTcp {
            addr: ws_bind,
            source,
        })?;
    let ws_addr = tcp_listener
        .local_addr()
        .map_err(|source| ServerError::BindTcp {
            addr: ws_bind,
            source,
        })?;

    let udp_socket =
        Arc::new(
            UdpSocket::bind(udp_bind)
                .await
                .map_err(|source| ServerError::BindUdp {
                    addr: udp_bind,
                    source,
                })?,
        );
    let udp_addr = udp_socket
        .local_addr()
        .map_err(|source| ServerError::BindUdp {
            addr: udp_bind,
            source,
        })?;

    if registrar_cfg.udp_echo_port.is_none() {
        registrar_cfg.udp_echo_port = Some(udp_addr.port());
    }

    let tls_acceptor = match options.tls_paths {
        Some((cert_path, key_path)) => Some(load_tls_acceptor(cert_path, key_path).await?),
        None => None,
    };
    tracing::info!(
        %ws_addr,
        %udp_addr,
        tls_enabled = tls_acceptor.is_some(),
        trust_proxy = options.trust_proxy,
        "Signaling server started"
    );

    let idle_timeout = registrar_cfg.ttl.saturating_add(WS_IDLE_TIMEOUT_MARGIN);
    let registrar = Arc::new(Mutex::new(Registrar::new(registrar_cfg)));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let next_conn_id = Arc::new(AtomicU64::new(1));
    let conn_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
    let ip_tracker = Arc::new(IpConnectionTracker::default());

    let udp_task = tokio::spawn(run_udp_echo(udp_socket, shutdown_rx.clone()));
    let purge_task = tokio::spawn(run_purge_loop(Arc::clone(&registrar), shutdown_rx.clone()));
    let accept_task = tokio::spawn(run_accept_loop(
        tcp_listener,
        tls_acceptor,
        registrar,
        next_conn_id,
        conn_semaphore,
        ip_tracker,
        options.trust_proxy,
        idle_timeout,
        shutdown_rx,
    ));

    Ok(RunningServer {
        ws_addr,
        udp_addr,
        shutdown: shutdown_tx,
        tasks: vec![udp_task, purge_task, accept_task],
    })
}

async fn load_tls_acceptor(cert_path: &Path, key_path: &Path) -> Result<TlsAcceptor, ServerError> {
    let cert_bytes = tokio::fs::read(cert_path)
        .await
        .map_err(|err| ServerError::LoadTlsCert {
            path: cert_path.to_path_buf(),
            reason: err.to_string(),
        })?;
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| ServerError::LoadTlsCert {
            path: cert_path.to_path_buf(),
            reason: err.to_string(),
        })?;

    let key_bytes = tokio::fs::read(key_path)
        .await
        .map_err(|err| ServerError::LoadTlsKey {
            path: key_path.to_path_buf(),
            reason: err.to_string(),
        })?;
    let key = PrivateKeyDer::from_pem_slice(&key_bytes).map_err(|err| ServerError::LoadTlsKey {
        path: key_path.to_path_buf(),
        reason: err.to_string(),
    })?;

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls_config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| ServerError::BuildTls(err.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|err| ServerError::BuildTls(err.to_string()))?;

    Ok(TlsAcceptor::from(Arc::new(tls_config)))
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    while !*shutdown.borrow_and_update() {
        if shutdown.changed().await.is_err() {
            break;
        }
    }
}

async fn run_udp_echo(socket: Arc<UdpSocket>, mut shutdown: watch::Receiver<bool>) {
    let mut buf = [0u8; 64];
    let mut rate_buckets: HashMap<IpAddr, (Instant, u32)> = HashMap::new();
    loop {
        tokio::select! {
            _ = wait_for_shutdown(&mut shutdown) => break,
            recv = socket.recv_from(&mut buf) => {
                match recv {
                    Ok((len, src_addr)) => {
                        if let Some(nonce) = decode_udp_probe(&buf[..len]) {
                            let now = Instant::now();
                            if !allow_udp_echo_request(&mut rate_buckets, src_addr.ip(), now) {
                                tracing::debug!(ip = %src_addr.ip(), "Rate-limited UDP echo request");
                                continue;
                            }
                            let reply = encode_udp_echo(nonce, src_addr);
                            if let Err(err) = socket.send_to(&reply, src_addr).await {
                                tracing::debug!(%err, "Failed to send UDP echo reply");
                            }
                        }
                    }
                    Err(err) => {
                        // Не завершаем UDP-echo на транзиентных ошибках сокета (например, WSAECONNRESET на Windows).
                        tracing::debug!(%err, "Transient UDP echo socket error");
                    }
                }
            }
        }
    }
}

fn allow_udp_echo_request(
    buckets: &mut HashMap<IpAddr, (Instant, u32)>,
    ip: IpAddr,
    now: Instant,
) -> bool {
    if !buckets.contains_key(&ip) && buckets.len() >= MAX_UDP_RATE_ENTRIES {
        buckets
            .retain(|_, (started, _)| now.saturating_duration_since(*started) <= UDP_ECHO_WINDOW);
        if buckets.len() >= MAX_UDP_RATE_ENTRIES
            && let Some(&oldest_ip) = buckets
                .iter()
                .min_by_key(|(_, (started, _))| *started)
                .map(|(addr, _)| addr)
        {
            buckets.remove(&oldest_ip);
        }
    }

    match buckets.get_mut(&ip) {
        Some((window_start, count))
            if now.saturating_duration_since(*window_start) <= UDP_ECHO_WINDOW =>
        {
            if *count >= MAX_UDP_ECHO_PER_WINDOW {
                return false;
            }
            *count = count.saturating_add(1);
            true
        }
        _ => {
            buckets.insert(ip, (now, 1));
            true
        }
    }
}

async fn run_purge_loop(registrar: Arc<Mutex<Registrar>>, mut shutdown: watch::Receiver<bool>) {
    let mut ticker = tokio::time::interval(Duration::from_secs(15));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = wait_for_shutdown(&mut shutdown) => break,
            _ = ticker.tick() => {
                let removed = {
                    let mut guard = registrar.lock().await;
                    guard.purge_expired(Instant::now())
                };
                if removed > 0 {
                    tracing::debug!(removed, "Purged expired signaling registrations");
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_accept_loop(
    listener: TcpListener,
    tls_acceptor: Option<TlsAcceptor>,
    registrar: Arc<Mutex<Registrar>>,
    next_conn_id: Arc<AtomicU64>,
    conn_semaphore: Arc<Semaphore>,
    ip_tracker: Arc<IpConnectionTracker>,
    trust_proxy: bool,
    idle_timeout: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = wait_for_shutdown(&mut shutdown) => break,
            accepted = listener.accept() => {
                let (stream, peer_addr) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!(%err, "TCP accept error");
                        continue;
                    }
                };
                let Ok(permit) = Arc::clone(&conn_semaphore).try_acquire_owned() else {
                    tracing::warn!(%peer_addr, "Signaling connection limit reached; rejecting TCP connection");
                    drop(stream);
                    continue;
                };
                let may_use_proxy = trust_proxy && peer_addr.ip().is_loopback();
                let pre_ip_guard = if may_use_proxy {
                    None
                } else {
                    match ip_tracker.try_acquire(peer_addr.ip()) {
                        Some(guard) => Some(guard),
                        None => {
                            tracing::warn!(ip = %peer_addr.ip(), "Per-IP signaling connection limit reached");
                            drop(stream);
                            continue;
                        }
                    }
                };
                let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                let registrar = Arc::clone(&registrar);
                let tls = tls_acceptor.clone();
                let ip_tracker = Arc::clone(&ip_tracker);
                let shutdown = shutdown.clone();

                tokio::spawn(async move {
                    let _permit = permit;
                    let _pre_ip_guard = pre_ip_guard;
                    if let Some(acceptor) = tls {
                        match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                            Ok(Ok(tls_stream)) => {
                                handle_ws_connection(
                                    conn_id,
                                    peer_addr,
                                    tls_stream,
                                    registrar,
                                    ip_tracker,
                                    trust_proxy,
                                    idle_timeout,
                                    shutdown,
                                )
                                .await;
                            }
                            Ok(Err(err)) => {
                                tracing::debug!(conn_id, %err, "TLS handshake failed");
                            }
                            Err(_) => {
                                tracing::debug!(conn_id, "TLS handshake timed out");
                            }
                        }
                    } else {
                        handle_ws_connection(
                            conn_id,
                            peer_addr,
                            stream,
                            registrar,
                            ip_tracker,
                            trust_proxy,
                            idle_timeout,
                            shutdown,
                        )
                        .await;
                    }
                });
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_ws_connection<S>(
    conn_id: u64,
    peer_addr: SocketAddr,
    stream: S,
    registrar: Arc<Mutex<Registrar>>,
    ip_tracker: Arc<IpConnectionTracker>,
    trust_proxy: bool,
    idle_timeout: Duration,
    mut shutdown: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let ws_cfg = WebSocketConfig::default()
        .max_message_size(Some(MAX_SIGNALING_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_SIGNALING_MESSAGE_BYTES));

    let allow_forwarded = trust_proxy && peer_addr.ip().is_loopback();
    let mut forwarded_ip: Option<IpAddr> = None;

    let handshake_res = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        accept_hdr_async_with_config(
            stream,
            |req: &HandshakeRequest, response: HandshakeResponse| {
                if allow_forwarded {
                    forwarded_ip = extract_forwarded_client_ip(req);
                }
                Ok(response)
            },
            Some(ws_cfg),
        ),
    )
    .await;

    let ws_stream = match handshake_res {
        Ok(Ok(ws)) => ws,
        Ok(Err(err)) => {
            tracing::debug!(conn_id, %err, "WebSocket handshake rejected");
            return;
        }
        Err(_) => {
            tracing::debug!(conn_id, "WebSocket handshake timed out");
            return;
        }
    };

    let remote_ip = forwarded_ip.unwrap_or_else(|| peer_addr.ip());
    // Для доверенного локального прокси ограничиваем подключения по извлечённому внешнему IP.
    let _forwarded_ip_guard = if allow_forwarded {
        match ip_tracker.try_acquire(remote_ip) {
            Some(guard) => Some(guard),
            None => {
                tracing::warn!(conn_id, %remote_ip, "Per-IP signaling connection limit reached");
                return;
            }
        }
    } else {
        None
    };

    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(32);
    let (writer_done_tx, writer_done_rx) = oneshot::channel::<()>();

    let writer = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let text = match encode_json_bounded(&msg) {
                Ok(t) => t,
                Err(err) => {
                    tracing::warn!(conn_id, %err, "Failed to encode server message");
                    continue;
                }
            };
            if ws_tx.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
        let _ = ws_tx.close().await;
        let _ = writer_done_tx.send(());
    });

    let mut idle_deadline = Instant::now() + idle_timeout;

    loop {
        tokio::select! {
            _ = wait_for_shutdown(&mut shutdown) => break,
            _ = tokio::time::sleep_until(idle_deadline) => {
                tracing::debug!(conn_id, "Closing idle signaling WebSocket connection");
                break;
            }
            frame = ws_rx.next() => {
                let keep_open = handle_incoming_ws_frame(
                    conn_id,
                    remote_ip,
                    frame,
                    &registrar,
                    &out_tx,
                )
                .await;
                if !keep_open {
                    break;
                }
                idle_deadline = Instant::now() + idle_timeout;
            }
        }
    }

    {
        let mut guard = registrar.lock().await;
        guard.unregister(conn_id);
    }
    drop(out_tx);
    let _ = writer_done_rx.await;
    if let Err(err) = writer.await {
        tracing::warn!(conn_id, %err, "WebSocket writer task exited unexpectedly");
    }
}

async fn handle_incoming_ws_frame(
    conn_id: u64,
    remote_ip: IpAddr,
    frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    registrar: &Mutex<Registrar>,
    out_tx: &mpsc::Sender<ServerMessage>,
) -> bool {
    match frame {
        Some(Ok(Message::Text(text))) => {
            if let Some(reply) =
                process_client_text(conn_id, remote_ip, text.as_str(), registrar, out_tx).await
                && out_tx.send(reply).await.is_err()
            {
                return false;
            }
            true
        }
        Some(Ok(Message::Binary(_))) => {
            let err_msg = ServerMessage::Error {
                code: SignalingErrorCode::InvalidRequest,
                message: "Binary frames are not supported".into(),
            };
            out_tx.send(err_msg).await.is_ok()
        }
        Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => true,
        Some(Ok(Message::Close(_))) | None => false,
        Some(Err(err)) => {
            tracing::debug!(conn_id, %err, "WebSocket receive error");
            false
        }
    }
}

async fn process_client_text(
    conn_id: u64,
    remote_ip: IpAddr,
    text: &str,
    registrar: &Mutex<Registrar>,
    out_tx: &mpsc::Sender<ServerMessage>,
) -> Option<ServerMessage> {
    let client_msg: ClientMessage = match decode_json_bounded(text) {
        Ok(msg) => msg,
        Err(err) => {
            return Some(ServerMessage::Error {
                code: SignalingErrorCode::InvalidRequest,
                message: err.to_string(),
            });
        }
    };

    let now = Instant::now();
    match client_msg {
        ClientMessage::Register {
            protocol_version,
            peer_id,
            candidates,
        } => {
            let mut guard = registrar.lock().await;
            let res = guard.register(
                conn_id,
                remote_ip,
                RegistrationRequest {
                    protocol_version,
                    peer_id,
                    candidates,
                },
                out_tx.clone(),
                now,
            );
            Some(res.unwrap_or_else(|e| e))
        }
        ClientMessage::UpdateCandidates { candidates } => {
            let mut guard = registrar.lock().await;
            guard.update_candidates(conn_id, candidates, now).err()
        }
        ClientMessage::Heartbeat => {
            let mut guard = registrar.lock().await;
            let res = guard.heartbeat(conn_id, now);
            Some(res.unwrap_or_else(|e| e))
        }
        ClientMessage::LookupAndPunch { target_code } => {
            let dispatch = {
                let mut guard = registrar.lock().await;
                guard.lookup_and_punch(conn_id, remote_ip, &target_code, now)
            };
            dispatch_punch_result(dispatch)
        }
        ClientMessage::RepunchByPeerId { target_peer_id } => {
            let dispatch = {
                let mut guard = registrar.lock().await;
                guard.repunch_by_peer_id(conn_id, remote_ip, &target_peer_id, now)
            };
            dispatch_punch_result(dispatch)
        }
    }
}

fn dispatch_punch_result(
    dispatch: Result<crate::registry::PunchDispatch, ServerMessage>,
) -> Option<ServerMessage> {
    match dispatch {
        Ok(d) => match d.target_sender.try_send(d.target_msg) {
            Ok(()) => Some(d.caller_msg),
            Err(_) => Some(ServerMessage::Error {
                code: SignalingErrorCode::CodeNotFound,
                message: "Target peer disconnected or overloaded during coordination".into(),
            }),
        },
        Err(err_msg) => Some(err_msg),
    }
}

fn extract_forwarded_client_ip(req: &HandshakeRequest) -> Option<IpAddr> {
    if let Some(xff) = req
        .headers()
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        && let Some(ip) = xff.rsplit(',').find_map(parse_forwarded_ip_token)
    {
        return Some(ip);
    }

    if let Some(forwarded) = req.headers().get("forwarded").and_then(|v| v.to_str().ok()) {
        for segment in forwarded.split([',', ';']).rev() {
            let trimmed = segment.trim();
            if trimmed
                .get(..4)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("for="))
                && let Some(ip) = parse_forwarded_ip_token(&trimmed[4..])
            {
                return Some(ip);
            }
        }
    }

    None
}

fn parse_forwarded_ip_token(raw: &str) -> Option<IpAddr> {
    let trimmed = raw.trim().trim_matches('"');
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return Some(ip);
    }
    if let Ok(sock) = trimmed.parse::<SocketAddr>() {
        return Some(sock.ip());
    }
    if let Some(inner) = trimmed.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        return inner.parse::<IpAddr>().ok();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use signaling_proto::{SIGNALING_PROTOCOL_VERSION, decode_udp_echo, encode_udp_probe};
    use tokio::net::UdpSocket;
    use tokio_tungstenite::connect_async;

    /// Проверяет сквозную регистрацию двух клиентов по WebSocket, отправку PunchCommand и UDP-echo.
    #[tokio::test]
    async fn end_to_end_ws_registration_punch_and_udp_echo()
    -> Result<(), Box<dyn std::error::Error>> {
        let server = start_server(
            "127.0.0.1:0".parse()?,
            "127.0.0.1:0".parse()?,
            None,
            RegistrarConfig::default(),
        )
        .await?;

        // 1. Проверяем UDP-echo порт.
        let udp = UdpSocket::bind("127.0.0.1:0").await?;
        let nonce = [0x42u8; 12];
        udp.send_to(&encode_udp_probe(nonce), server.udp_addr)
            .await?;
        let mut buf = [0u8; 128];
        let (n, _) = udp.recv_from(&mut buf).await?;
        let observed = decode_udp_echo(&buf[..n], nonce).ok_or("invalid udp echo")?;
        assert_eq!(observed.port(), udp.local_addr()?.port());

        // 2. Подключаем двух WebSocket-клиентов.
        let ws_url = format!("ws://{}", server.ws_addr);
        let (mut ws_a, _) = connect_async(&ws_url).await?;
        let (mut ws_b, _) = connect_async(&ws_url).await?;

        ws_a.send(Message::Text(
            encode_json_bounded(&ClientMessage::Register {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: "peer-a".into(),
                candidates: vec!["/ip4/127.0.0.1/tcp/5001".into()],
            })?
            .into(),
        ))
        .await?;
        ws_b.send(Message::Text(
            encode_json_bounded(&ClientMessage::Register {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: "peer-b".into(),
                candidates: vec!["/ip4/127.0.0.1/tcp/5002".into()],
            })?
            .into(),
        ))
        .await?;

        let Some(Ok(Message::Text(reg_a))) = ws_a.next().await else {
            return Err("expected register response A".into());
        };
        let Some(Ok(Message::Text(reg_b))) = ws_b.next().await else {
            return Err("expected register response B".into());
        };
        let ServerMessage::Registered {
            udp_echo_port: port_a,
            ..
        } = decode_json_bounded(reg_a.as_str())?
        else {
            return Err("expected Registered A".into());
        };
        let ServerMessage::Registered { code: code_b, .. } = decode_json_bounded(reg_b.as_str())?
        else {
            return Err("expected Registered B".into());
        };
        assert_eq!(port_a, Some(server.udp_addr.port()));

        // A ищет B по временному коду -> оба получают PunchCommand.
        ws_a.send(Message::Text(
            encode_json_bounded(&ClientMessage::LookupAndPunch {
                target_code: code_b,
            })?
            .into(),
        ))
        .await?;

        let Some(Ok(Message::Text(punch_a))) = ws_a.next().await else {
            return Err("expected punch for A".into());
        };
        let Some(Ok(Message::Text(punch_b))) = ws_b.next().await else {
            return Err("expected punch for B".into());
        };
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(punch_a.as_str())?,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == "peer-b"
        ));
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(punch_b.as_str())?,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == "peer-a"
        ));

        // Проверка лимита размера сообщения (> 64 KiB) на сервере.
        let oversized = "x".repeat(MAX_SIGNALING_MESSAGE_BYTES + 256);
        let _ = ws_a.send(Message::Text(oversized.into())).await;
        let closed_or_err = ws_a.next().await;
        assert!(
            matches!(
                closed_or_err,
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None
            ),
            "oversized message must terminate ws connection"
        );

        let _ = ws_b.close(None).await;
        server.shutdown().await;
        Ok(())
    }

    /// Проверяет поддержку `--trust-proxy` (`X-Forwarded-For` от loopback) и ошибку при отсутствии TLS-файла.
    #[tokio::test]
    async fn honors_trust_proxy_from_loopback_and_rejects_missing_tls()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue};

        let missing_tls = start_server(
            "127.0.0.1:0".parse()?,
            "127.0.0.1:0".parse()?,
            Some((
                Path::new("nonexistent-cert.pem"),
                Path::new("nonexistent-key.pem"),
            )),
            RegistrarConfig::default(),
        )
        .await;
        assert!(matches!(missing_tls, Err(ServerError::LoadTlsCert { .. })));

        let server = start_server_with_options(
            "127.0.0.1:0".parse()?,
            "127.0.0.1:0".parse()?,
            ServerOptions {
                tls_paths: None,
                trust_proxy: true,
            },
            RegistrarConfig::default(),
        )
        .await?;

        let mut req = format!("ws://{}", server.ws_addr).into_client_request()?;
        req.headers_mut().insert(
            "x-forwarded-for",
            HeaderValue::from_static("10.0.0.1, 203.0.113.42"),
        );
        let (mut ws, _) = connect_async(req).await?;
        ws.send(Message::Text(
            encode_json_bounded(&ClientMessage::Register {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: "proxied-peer".into(),
                candidates: vec![],
            })?
            .into(),
        ))
        .await?;

        let Some(Ok(Message::Text(reply))) = ws.next().await else {
            return Err("expected Registered message".into());
        };
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(reply.as_str())?,
            ServerMessage::Registered {
                observed_ip: Some(ip),
                ..
            } if ip == "203.0.113.42"
        ));

        let _ = ws.close(None).await;
        server.shutdown().await;
        Ok(())
    }

    /// Проверяет отправку `RepunchByPeerId` через WebSocket для повторного пробития NAT.
    #[tokio::test]
    async fn repunch_by_peer_id_over_websocket_exchanges_punches()
    -> Result<(), Box<dyn std::error::Error>> {
        let server = start_server(
            "127.0.0.1:0".parse()?,
            "127.0.0.1:0".parse()?,
            None,
            RegistrarConfig::default(),
        )
        .await?;

        let ws_url = format!("ws://{}", server.ws_addr);
        let (mut ws_a, _) = connect_async(&ws_url).await?;
        let (mut ws_b, _) = connect_async(&ws_url).await?;

        ws_a.send(Message::Text(
            encode_json_bounded(&ClientMessage::Register {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: "peer-a".into(),
                candidates: vec!["/ip4/127.0.0.1/tcp/6101".into()],
            })?
            .into(),
        ))
        .await?;
        ws_b.send(Message::Text(
            encode_json_bounded(&ClientMessage::Register {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: "peer-b".into(),
                candidates: vec!["/ip4/127.0.0.1/tcp/6102".into()],
            })?
            .into(),
        ))
        .await?;

        let Some(Ok(Message::Text(reg_a))) = ws_a.next().await else {
            return Err("expected register response A".into());
        };
        let Some(Ok(Message::Text(reg_b))) = ws_b.next().await else {
            return Err("expected register response B".into());
        };
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(reg_a.as_str())?,
            ServerMessage::Registered { .. }
        ));
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(reg_b.as_str())?,
            ServerMessage::Registered { .. }
        ));

        ws_a.send(Message::Text(
            encode_json_bounded(&ClientMessage::RepunchByPeerId {
                target_peer_id: "peer-b".into(),
            })?
            .into(),
        ))
        .await?;

        let Some(Ok(Message::Text(punch_a))) = ws_a.next().await else {
            return Err("expected punch for A".into());
        };
        let Some(Ok(Message::Text(punch_b))) = ws_b.next().await else {
            return Err("expected punch for B".into());
        };
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(punch_a.as_str())?,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == "peer-b"
        ));
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(punch_b.as_str())?,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == "peer-a"
        ));

        let _ = ws_a.close(None).await;
        let _ = ws_b.close(None).await;
        server.shutdown().await;
        Ok(())
    }

    /// Проверяет разбор `Forwarded: for=...`, правого IP в `X-Forwarded-For` и игнорирование без `--trust-proxy`.
    #[tokio::test]
    async fn parses_forwarded_header_and_ignores_proxy_headers_when_untrusted()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue};

        // 1. `--trust-proxy` парсит `Forwarded: for="[2001:db8::1]:443";proto=https`.
        let trusted = start_server_with_options(
            "127.0.0.1:0".parse()?,
            "127.0.0.1:0".parse()?,
            ServerOptions {
                tls_paths: None,
                trust_proxy: true,
            },
            RegistrarConfig::default(),
        )
        .await?;

        let mut req_fwd = format!("ws://{}", trusted.ws_addr).into_client_request()?;
        req_fwd.headers_mut().insert(
            "forwarded",
            HeaderValue::from_static("for=198.51.100.1, for=\"[2001:db8::1]:443\";proto=https"),
        );
        let (mut ws_fwd, _) = connect_async(req_fwd).await?;
        ws_fwd
            .send(Message::Text(
                encode_json_bounded(&ClientMessage::Register {
                    protocol_version: SIGNALING_PROTOCOL_VERSION,
                    peer_id: "fwd-peer".into(),
                    candidates: vec![],
                })?
                .into(),
            ))
            .await?;
        let Some(Ok(Message::Text(reply_fwd))) = ws_fwd.next().await else {
            return Err("expected Registered".into());
        };
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(reply_fwd.as_str())?,
            ServerMessage::Registered {
                observed_ip: Some(ip),
                ..
            } if ip == "2001:db8::1"
        ));
        let _ = ws_fwd.close(None).await;
        trusted.shutdown().await;

        // 2. Без `--trust-proxy` прокси-заголовки с loopback игнорируются.
        let untrusted = start_server(
            "127.0.0.1:0".parse()?,
            "127.0.0.1:0".parse()?,
            None,
            RegistrarConfig::default(),
        )
        .await?;
        let mut req_spoof = format!("ws://{}", untrusted.ws_addr).into_client_request()?;
        req_spoof
            .headers_mut()
            .insert("x-forwarded-for", HeaderValue::from_static("198.51.100.77"));
        let (mut ws_spoof, _) = connect_async(req_spoof).await?;
        ws_spoof
            .send(Message::Text(
                encode_json_bounded(&ClientMessage::Register {
                    protocol_version: SIGNALING_PROTOCOL_VERSION,
                    peer_id: "untrusted-peer".into(),
                    candidates: vec![],
                })?
                .into(),
            ))
            .await?;
        let Some(Ok(Message::Text(reply_spoof))) = ws_spoof.next().await else {
            return Err("expected Registered".into());
        };
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(reply_spoof.as_str())?,
            ServerMessage::Registered {
                observed_ip: Some(ip),
                ..
            } if ip == "127.0.0.1"
        ));
        let _ = ws_spoof.close(None).await;
        untrusted.shutdown().await;
        Ok(())
    }

    /// Проверяет ограничение числа одновременных WS-подключений с одного IP (`MAX_CONNECTIONS_PER_IP`)
    /// и throttling UDP-эхо зонда (`allow_udp_echo_request`).
    #[tokio::test]
    async fn enforces_per_ip_ws_limit_and_udp_echo_rate_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        let server = start_server(
            "127.0.0.1:0".parse()?,
            "127.0.0.1:0".parse()?,
            None,
            RegistrarConfig::default(),
        )
        .await?;
        let ws_url = format!("ws://{}", server.ws_addr);

        let mut open_conns = Vec::with_capacity(MAX_CONNECTIONS_PER_IP);
        for _ in 0..MAX_CONNECTIONS_PER_IP {
            let (ws, _) = connect_async(&ws_url).await?;
            open_conns.push(ws);
        }
        // Следующее соединение сверх MAX_CONNECTIONS_PER_IP должно быть отклонено сервером.
        assert!(connect_async(&ws_url).await.is_err());

        for mut ws in open_conns {
            let _ = ws.close(None).await;
        }
        server.shutdown().await;

        let mut udp_buckets = HashMap::new();
        let now = Instant::now();
        let ip: IpAddr = "198.51.100.5".parse()?;
        for _ in 0..MAX_UDP_ECHO_PER_WINDOW {
            assert!(allow_udp_echo_request(&mut udp_buckets, ip, now));
        }
        assert!(!allow_udp_echo_request(&mut udp_buckets, ip, now));
        assert!(allow_udp_echo_request(
            &mut udp_buckets,
            ip,
            now + UDP_ECHO_WINDOW + Duration::from_secs(1),
        ));
        Ok(())
    }
}
