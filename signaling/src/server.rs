//! WebSocket-сервер и UDP-echo обработчик для signaling-регистратора Peerly.

use crate::registry::{Registrar, RegistrarConfig, RegistrationRequest};
use futures::{SinkExt, StreamExt};
use libp2p_identity::PublicKey;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use signaling_proto::{
    ClientMessage, MAX_PUBLIC_KEY_PROTO_LEN, MAX_SIGNALING_MESSAGE_BYTES, MAX_SIGNATURE_LEN,
    REGISTER_CHALLENGE_LEN, SIGNALING_PROTOCOL_VERSION, ServerMessage, SignalingErrorCode,
    build_register_proof_payload, decode_hex, decode_json_bounded, decode_udp_probe, encode_hex,
    encode_json_bounded, encode_udp_echo,
};
use std::collections::{HashMap, VecDeque};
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
/// Длина окна ограничения частоты `Register` на одном соединении.
const REGISTER_WINDOW: Duration = Duration::from_secs(60);
/// Максимальное число попыток `Register` за окно на одном соединении.
const MAX_REGISTERS_PER_WINDOW: u32 = 5;
/// Длина окна ограничения частоты `Heartbeat` на одном соединении.
const HEARTBEAT_WINDOW: Duration = Duration::from_secs(10);
/// Максимальное число `Heartbeat` за окно на одном соединении.
const MAX_HEARTBEATS_PER_WINDOW: u32 = 10;
/// Длина окна ограничения частоты невалидных/бинарных фреймов.
const INVALID_FRAME_WINDOW: Duration = Duration::from_secs(10);
/// Максимальное число невалидных/бинарных фреймов за окно до закрытия соединения.
const MAX_INVALID_FRAMES_PER_WINDOW: u32 = 10;

/// Скользящий счётчик событий одного типа для защиты одного соединения от флуда.
struct FixedWindowCounter {
    window_start: Instant,
    window: Duration,
    count: u32,
    limit: u32,
}

impl FixedWindowCounter {
    fn new(now: Instant, window: Duration, limit: u32) -> Self {
        Self {
            window_start: now,
            window,
            count: 0,
            limit,
        }
    }

    fn allow(&mut self, now: Instant) -> bool {
        if now.saturating_duration_since(self.window_start) > self.window {
            self.window_start = now;
            self.count = 0;
        }
        if self.count >= self.limit {
            return false;
        }
        self.count = self.count.saturating_add(1);
        true
    }
}

/// Состояние безопасности и лимитов одного активного WebSocket-соединения.
struct ConnSecurityState {
    challenge_nonce: [u8; REGISTER_CHALLENGE_LEN],
    register_limit: FixedWindowCounter,
    heartbeat_limit: FixedWindowCounter,
    invalid_limit: FixedWindowCounter,
    is_registered: bool,
}

impl ConnSecurityState {
    fn new(challenge_nonce: [u8; REGISTER_CHALLENGE_LEN], now: Instant) -> Self {
        Self {
            challenge_nonce,
            register_limit: FixedWindowCounter::new(now, REGISTER_WINDOW, MAX_REGISTERS_PER_WINDOW),
            heartbeat_limit: FixedWindowCounter::new(
                now,
                HEARTBEAT_WINDOW,
                MAX_HEARTBEATS_PER_WINDOW,
            ),
            invalid_limit: FixedWindowCounter::new(
                now,
                INVALID_FRAME_WINDOW,
                MAX_INVALID_FRAMES_PER_WINDOW,
            ),
            is_registered: false,
        }
    }
}

/// Таблица лимитов UDP-echo с амортизированным `O(1)` вытеснением по FIFO.
#[derive(Default)]
struct UdpRateLimiter {
    buckets: HashMap<IpAddr, (Instant, u32)>,
    order: VecDeque<(Instant, IpAddr)>,
}

impl UdpRateLimiter {
    fn allow(&mut self, ip: IpAddr, now: Instant) -> bool {
        if !self.buckets.contains_key(&ip) && self.buckets.len() >= MAX_UDP_RATE_ENTRIES {
            while let Some(&(ts, front_ip)) = self.order.front() {
                let expired = now.saturating_duration_since(ts) > UDP_ECHO_WINDOW;
                if !expired && self.buckets.len() < MAX_UDP_RATE_ENTRIES {
                    break;
                }
                self.order.pop_front();
                if self
                    .buckets
                    .get(&front_ip)
                    .is_some_and(|(started, _)| *started == ts)
                {
                    self.buckets.remove(&front_ip);
                }
            }
        }

        match self.buckets.get_mut(&ip) {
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
                self.buckets.insert(ip, (now, 1));
                self.order.push_back((now, ip));
                true
            }
        }
    }
}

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
    let mut rate_limiter = UdpRateLimiter::default();
    loop {
        tokio::select! {
            _ = wait_for_shutdown(&mut shutdown) => break,
            recv = socket.recv_from(&mut buf) => {
                match recv {
                    Ok((len, src_addr)) => {
                        if let Some(nonce) = decode_udp_probe(&buf[..len]) {
                            let now = Instant::now();
                            if !rate_limiter.allow(src_addr.ip(), now) {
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

#[cfg(test)]
fn allow_udp_echo_request(
    buckets: &mut HashMap<IpAddr, (Instant, u32)>,
    ip: IpAddr,
    now: Instant,
) -> bool {
    let mut limiter = UdpRateLimiter {
        buckets: std::mem::take(buckets),
        order: VecDeque::new(),
    };
    let allowed = limiter.allow(ip, now);
    *buckets = limiter.buckets;
    allowed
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
    let mut ws_tasks = tokio::task::JoinSet::new();
    loop {
        // Периодически собираем уже завершившиеся задачи WS, чтобы JoinSet не рос в памяти.
        while ws_tasks.try_join_next().is_some() {}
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

                ws_tasks.spawn(async move {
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
    while let Some(res) = ws_tasks.join_next().await {
        if let Err(err) = res {
            tracing::debug!(%err, "WebSocket handler task terminated with error");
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

    let mut challenge_nonce = [0u8; REGISTER_CHALLENGE_LEN];
    if let Err(err) = getrandom::fill(&mut challenge_nonce) {
        tracing::error!(conn_id, %err, "Failed to generate registration challenge nonce");
        return;
    }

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

    if out_tx
        .send(ServerMessage::Challenge {
            protocol_version: SIGNALING_PROTOCOL_VERSION,
            nonce_hex: encode_hex(&challenge_nonce),
        })
        .await
        .is_err()
    {
        drop(out_tx);
        let _ = writer_done_rx.await;
        return;
    }

    let mut sec = ConnSecurityState::new(challenge_nonce, Instant::now());
    let mut idle_deadline = Instant::now() + idle_timeout;

    loop {
        tokio::select! {
            _ = wait_for_shutdown(&mut shutdown) => break,
            _ = tokio::time::sleep_until(idle_deadline) => {
                tracing::debug!(conn_id, "Closing idle signaling WebSocket connection");
                break;
            }
            frame = ws_rx.next() => {
                let (keep_open, refresh_idle) = handle_incoming_ws_frame(
                    conn_id,
                    remote_ip,
                    frame,
                    &registrar,
                    &out_tx,
                    &mut sec,
                )
                .await;
                if !keep_open {
                    break;
                }
                if refresh_idle {
                    idle_deadline = Instant::now() + idle_timeout;
                }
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

/// Обрабатывает один WebSocket-фрейм. Возвращает `(keep_open, refresh_idle_deadline)`.
async fn handle_incoming_ws_frame(
    conn_id: u64,
    remote_ip: IpAddr,
    frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    registrar: &Mutex<Registrar>,
    out_tx: &mpsc::Sender<ServerMessage>,
    sec: &mut ConnSecurityState,
) -> (bool, bool) {
    let now = Instant::now();
    match frame {
        Some(Ok(Message::Text(text))) => {
            let (reply, valid_activity) = process_client_text(
                conn_id,
                remote_ip,
                text.as_str(),
                registrar,
                out_tx,
                sec,
                now,
            )
            .await;
            if let Some(msg) = reply
                && out_tx.send(msg).await.is_err()
            {
                return (false, false);
            }
            if !valid_activity && !sec.invalid_limit.allow(now) {
                tracing::debug!(conn_id, %remote_ip, "Closing connection after repeated invalid frames");
                return (false, false);
            }
            (true, sec.is_registered && valid_activity)
        }
        Some(Ok(Message::Binary(_))) => {
            if !sec.invalid_limit.allow(now) {
                return (false, false);
            }
            let err_msg = ServerMessage::Error {
                code: SignalingErrorCode::InvalidRequest,
                message: "Binary frames are not supported".into(),
            };
            (out_tx.send(err_msg).await.is_ok(), false)
        }
        Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {
            // Незарегистрированные клиенты не могут удерживать WS-слот через Ping/Pong.
            (true, sec.is_registered)
        }
        Some(Ok(Message::Close(_))) | None => (false, false),
        Some(Err(err)) => {
            tracing::debug!(conn_id, %err, "WebSocket receive error");
            (false, false)
        }
    }
}

/// Проверяет криптографическое доказательство владения `PeerId` (вне глобальной блокировки реестра).
fn verify_registration_proof(
    nonce: &[u8; REGISTER_CHALLENGE_LEN],
    peer_id: &str,
    public_key_hex: &str,
    signature_hex: &str,
) -> Result<(), ServerMessage> {
    let pub_bytes = decode_hex(public_key_hex).map_err(|_| ServerMessage::Error {
        code: SignalingErrorCode::InvalidRequest,
        message: "Invalid public key encoding".into(),
    })?;
    let sig_bytes = decode_hex(signature_hex).map_err(|_| ServerMessage::Error {
        code: SignalingErrorCode::InvalidRequest,
        message: "Invalid signature encoding".into(),
    })?;
    if pub_bytes.is_empty()
        || pub_bytes.len() > MAX_PUBLIC_KEY_PROTO_LEN
        || sig_bytes.is_empty()
        || sig_bytes.len() > MAX_SIGNATURE_LEN
    {
        return Err(ServerMessage::Error {
            code: SignalingErrorCode::InvalidRequest,
            message: "Invalid public key or signature length".into(),
        });
    }
    let public_key =
        PublicKey::try_decode_protobuf(&pub_bytes).map_err(|_| ServerMessage::Error {
            code: SignalingErrorCode::InvalidRequest,
            message: "Invalid libp2p public key protobuf".into(),
        })?;
    if public_key.to_peer_id().to_base58() != peer_id {
        return Err(ServerMessage::Error {
            code: SignalingErrorCode::InvalidRequest,
            message: "Public key does not match claimed PeerId".into(),
        });
    }
    let payload = build_register_proof_payload(nonce, peer_id);
    if !public_key.verify(&payload, &sig_bytes) {
        return Err(ServerMessage::Error {
            code: SignalingErrorCode::InvalidRequest,
            message: "Invalid registration challenge signature".into(),
        });
    }
    Ok(())
}

async fn process_client_text(
    conn_id: u64,
    remote_ip: IpAddr,
    text: &str,
    registrar: &Mutex<Registrar>,
    out_tx: &mpsc::Sender<ServerMessage>,
    sec: &mut ConnSecurityState,
    now: Instant,
) -> (Option<ServerMessage>, bool) {
    let client_msg: ClientMessage = match decode_json_bounded(text) {
        Ok(msg) => msg,
        Err(err) => {
            return (
                Some(ServerMessage::Error {
                    code: SignalingErrorCode::InvalidRequest,
                    message: err.to_string(),
                }),
                false,
            );
        }
    };

    match client_msg {
        ClientMessage::Register {
            protocol_version,
            peer_id,
            candidates,
            public_key_hex,
            signature_hex,
        } => {
            if !sec.register_limit.allow(now) {
                return (
                    Some(ServerMessage::Error {
                        code: SignalingErrorCode::RateLimited,
                        message: "Too many registration attempts; try again later".into(),
                    }),
                    false,
                );
            }
            if protocol_version != SIGNALING_PROTOCOL_VERSION {
                return (
                    Some(ServerMessage::Error {
                        code: SignalingErrorCode::IncompatibleVersion,
                        message: format!(
                            "Incompatible signaling protocol version: expected {SIGNALING_PROTOCOL_VERSION}, got {protocol_version}"
                        ),
                    }),
                    false,
                );
            }
            if let Err(err_msg) = verify_registration_proof(
                &sec.challenge_nonce,
                &peer_id,
                &public_key_hex,
                &signature_hex,
            ) {
                return (Some(err_msg), false);
            }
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
            let ok = res.is_ok();
            if ok {
                sec.is_registered = true;
            }
            (Some(res.unwrap_or_else(|e| e)), ok)
        }
        ClientMessage::UpdateCandidates { candidates } => {
            let mut guard = registrar.lock().await;
            let err = guard.update_candidates(conn_id, candidates, now).err();
            let ok = err.is_none();
            (err, ok)
        }
        ClientMessage::Heartbeat => {
            if !sec.heartbeat_limit.allow(now) {
                return (
                    Some(ServerMessage::Error {
                        code: SignalingErrorCode::RateLimited,
                        message: "Too many heartbeat messages".into(),
                    }),
                    false,
                );
            }
            let mut guard = registrar.lock().await;
            let res = guard.heartbeat(conn_id, now);
            let ok = res.is_ok();
            (Some(res.unwrap_or_else(|e| e)), ok)
        }
        ClientMessage::LookupAndPunch { target_code } => {
            let dispatch = {
                let mut guard = registrar.lock().await;
                guard.lookup_and_punch(conn_id, remote_ip, &target_code, now)
            };
            let ok = dispatch.is_ok();
            (dispatch_punch_result(dispatch), ok)
        }
        ClientMessage::RepunchByPeerId { target_peer_id } => {
            let dispatch = {
                let mut guard = registrar.lock().await;
                guard.repunch_by_peer_id(conn_id, remote_ip, &target_peer_id, now)
            };
            let ok = dispatch.is_ok();
            (dispatch_punch_result(dispatch), ok)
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
    // Разбираем все заголовки в обратном порядке, чтобы корректно брать правый IP, добавленный прокси.
    for value in req.headers().get_all("x-forwarded-for").iter().rev() {
        if let Ok(xff) = value.to_str()
            && let Some(ip) = xff.rsplit(',').find_map(parse_forwarded_ip_token)
        {
            return Some(ip);
        }
    }

    for value in req.headers().get_all("forwarded").iter().rev() {
        if let Ok(forwarded) = value.to_str() {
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

        // Вспомогательная функция v2-регистрации через challenge-response для тестов.
        async fn register_with_challenge<S>(
            ws: &mut tokio_tungstenite::WebSocketStream<S>,
            keypair: &libp2p_identity::Keypair,
            claimed_peer_id: Option<&str>,
            candidates: Vec<String>,
        ) -> Result<(String, ServerMessage), Box<dyn std::error::Error>>
        where
            S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        {
            let Some(Ok(Message::Text(chal_text))) = ws.next().await else {
                return Err("expected Challenge frame".into());
            };
            let ServerMessage::Challenge {
                protocol_version,
                nonce_hex,
            } = decode_json_bounded(chal_text.as_str())?
            else {
                return Err("expected ServerMessage::Challenge".into());
            };
            assert_eq!(protocol_version, SIGNALING_PROTOCOL_VERSION);
            let nonce: [u8; REGISTER_CHALLENGE_LEN] = decode_hex(&nonce_hex)?
                .try_into()
                .map_err(|_| "bad nonce len")?;
            let peer_id = claimed_peer_id
                .map(str::to_string)
                .unwrap_or_else(|| keypair.public().to_peer_id().to_base58());
            let payload = build_register_proof_payload(&nonce, &peer_id);
            let sig = keypair.sign(&payload)?;
            ws.send(Message::Text(
                encode_json_bounded(&ClientMessage::Register {
                    protocol_version: SIGNALING_PROTOCOL_VERSION,
                    peer_id: peer_id.clone(),
                    candidates,
                    public_key_hex: encode_hex(&keypair.public().encode_protobuf()),
                    signature_hex: encode_hex(&sig),
                })?
                .into(),
            ))
            .await?;
            let Some(Ok(Message::Text(reply))) = ws.next().await else {
                return Err("expected register response".into());
            };
            Ok((peer_id, decode_json_bounded(reply.as_str())?))
        }

        // 2. Подключаем двух WebSocket-клиентов.
        let ws_url = format!("ws://{}", server.ws_addr);
        let (mut ws_a, _) = connect_async(&ws_url).await?;
        let (mut ws_b, _) = connect_async(&ws_url).await?;
        let key_a = libp2p_identity::Keypair::generate_ed25519();
        let key_b = libp2p_identity::Keypair::generate_ed25519();

        let (peer_a, reg_a) = register_with_challenge(
            &mut ws_a,
            &key_a,
            None,
            vec!["/ip4/127.0.0.1/tcp/5001".into()],
        )
        .await?;
        let (peer_b, reg_b) = register_with_challenge(
            &mut ws_b,
            &key_b,
            None,
            vec!["/ip4/127.0.0.1/tcp/5002".into()],
        )
        .await?;
        let ServerMessage::Registered {
            udp_echo_port: port_a,
            ..
        } = reg_a
        else {
            return Err("expected Registered A".into());
        };
        let ServerMessage::Registered { code: code_b, .. } = reg_b else {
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
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == peer_b
        ));
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(punch_b.as_str())?,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == peer_a
        ));

        // Попытка подмены чужого PeerId должна быть отклонена.
        let (mut ws_attacker, _) = connect_async(&ws_url).await?;
        let key_attacker = libp2p_identity::Keypair::generate_ed25519();
        let (_, spoof_reply) =
            register_with_challenge(&mut ws_attacker, &key_attacker, Some(&peer_b), vec![]).await?;
        assert!(matches!(
            spoof_reply,
            ServerMessage::Error {
                code: SignalingErrorCode::InvalidRequest,
                ..
            }
        ));
        let _ = ws_attacker.close(None).await;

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

    async fn register_test_ws_peer<S>(
        ws: &mut tokio_tungstenite::WebSocketStream<S>,
        keypair: &libp2p_identity::Keypair,
        candidates: Vec<String>,
    ) -> Result<(String, ServerMessage), Box<dyn std::error::Error>>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let Some(Ok(Message::Text(chal_text))) = ws.next().await else {
            return Err("expected Challenge frame".into());
        };
        let ServerMessage::Challenge { nonce_hex, .. } = decode_json_bounded(chal_text.as_str())?
        else {
            return Err("expected ServerMessage::Challenge".into());
        };
        let nonce: [u8; REGISTER_CHALLENGE_LEN] = decode_hex(&nonce_hex)?
            .try_into()
            .map_err(|_| "bad nonce len")?;
        let peer_id = keypair.public().to_peer_id().to_base58();
        let payload = build_register_proof_payload(&nonce, &peer_id);
        let sig = keypair.sign(&payload)?;
        ws.send(Message::Text(
            encode_json_bounded(&ClientMessage::Register {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: peer_id.clone(),
                candidates,
                public_key_hex: encode_hex(&keypair.public().encode_protobuf()),
                signature_hex: encode_hex(&sig),
            })?
            .into(),
        ))
        .await?;
        let Some(Ok(Message::Text(reply))) = ws.next().await else {
            return Err("expected Registered message".into());
        };
        Ok((peer_id, decode_json_bounded(reply.as_str())?))
    }

    /// Проверяет поддержку `--trust-proxy` (`X-Forwarded-For` от loopback, в т.ч. нескольких заголовков) и ошибку при отсутствии TLS-файла.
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
        req.headers_mut()
            .append("x-forwarded-for", HeaderValue::from_static("198.51.100.1"));
        req.headers_mut().append(
            "x-forwarded-for",
            HeaderValue::from_static("10.0.0.1, 203.0.113.42"),
        );
        let (mut ws, _) = connect_async(req).await?;
        let key = libp2p_identity::Keypair::generate_ed25519();
        let (_, reply) = register_test_ws_peer(&mut ws, &key, vec![]).await?;
        assert!(matches!(
            reply,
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
        let key_a = libp2p_identity::Keypair::generate_ed25519();
        let key_b = libp2p_identity::Keypair::generate_ed25519();

        let (peer_a, reg_a) =
            register_test_ws_peer(&mut ws_a, &key_a, vec!["/ip4/127.0.0.1/tcp/6101".into()])
                .await?;
        let (peer_b, reg_b) =
            register_test_ws_peer(&mut ws_b, &key_b, vec!["/ip4/127.0.0.1/tcp/6102".into()])
                .await?;
        assert!(matches!(reg_a, ServerMessage::Registered { .. }));
        assert!(matches!(reg_b, ServerMessage::Registered { .. }));

        ws_a.send(Message::Text(
            encode_json_bounded(&ClientMessage::RepunchByPeerId {
                target_peer_id: peer_b.clone(),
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
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == peer_b
        ));
        assert!(matches!(
            decode_json_bounded::<ServerMessage>(punch_b.as_str())?,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == peer_a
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
        let key_fwd = libp2p_identity::Keypair::generate_ed25519();
        let (_, reply_fwd) = register_test_ws_peer(&mut ws_fwd, &key_fwd, vec![]).await?;
        assert!(matches!(
            reply_fwd,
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
        let key_spoof = libp2p_identity::Keypair::generate_ed25519();
        let (_, reply_spoof) = register_test_ws_peer(&mut ws_spoof, &key_spoof, vec![]).await?;
        assert!(matches!(
            reply_spoof,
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
