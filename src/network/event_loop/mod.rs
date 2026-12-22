//! Главный цикл ядра: владение `Swarm`, `PeerCatalog`, `RequestDispatcher`, `ActiveSession` и I/O-координация.

mod command_handlers;
mod io_handlers;
mod swarm_handlers;
#[cfg(test)]
mod tests;

use super::model::dispatcher::{PendingOffer, PendingRequest, RequestDispatcher};
use super::model::protocol::{
    ChunkRequest, ChunkResponse, FileOfferRequest, FileOfferResponse, PROTOCOL_VERSION, Request,
    Response,
};
use super::peer_catalog::PeerCatalog;
use super::signaling::{self, SignalingCommand, SignalingEvent};
#[cfg(test)]
use super::swarm::REQUEST_TIMEOUT;
use super::swarm::{PeerlyBehaviour, PeerlyBehaviourEvent};
use super::upnp::{self, UpnpEvent};
use crate::app::handle::{
    AppCommand, AppSnapshot, NatStatus, SignalingStatus, TransferDirection, TransferStage,
    build_updated_config, resolve_effective_download_dir, validate_direct_peer_address,
};
use crate::app::history::{
    HISTORY_FILE_NAME, TransferHistoryEntry, TransferHistoryOutcome, current_unix_secs,
    load_history, push_history_entry, save_history, trim_history_entries,
};
use crate::app::session::{
    ActiveSession, IncomingResumeAction, IncomingSession, IncomingStep, NextIncomingFile,
    OutgoingSession, negotiate_chunk_size,
};
use crate::core::toml::config::{Config, ConfigStore};
use crate::errors::Storage;
#[cfg(test)]
use crate::storage::chunker::DEFAULT_CHUNK_SIZE;
use crate::storage::chunker::{ChunkFile, MAX_CHUNK_SIZE};
use crate::storage::manifest::{PreparedBatch, collect_and_hash_sources, resolve_destination_path};
use crate::storage::resume::{FileResumeState, plan_destination_resume};
use futures::StreamExt;
use libp2p::{
    Multiaddr, PeerId, Swarm, identify, mdns,
    multiaddr::Protocol,
    request_response::{
        Event, InboundFailure, InboundRequestId, Message, OutboundFailure, OutboundRequestId,
        ResponseChannel,
    },
    swarm::{DialError, SwarmEvent, dial_opts::DialOpts},
};
use std::collections::HashMap;
use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use uuid::Uuid;

/// Ёмкость внутреннего канала результатов фоновых файловых задач.
const IO_EVENT_CAPACITY: usize = 32;
/// Ёмкость каналов взаимодействия с клиентом signaling.
const SIGNALING_CHANNEL_CAPACITY: usize = 128;
/// Ёмкость канала событий от фонового воркера UPnP.
const UPNP_CHANNEL_CAPACITY: usize = 16;
/// Максимальное число неподтверждённых внешних адресов от `Identify`.
const MAX_CANDIDATE_EXTERNAL_ADDRS: usize = 64;
/// Таймаут застоя активной передачи (при отсутствии прогресса чанков в течение 60 секунд).
const ACTIVE_TRANSFER_STALL_TIMEOUT: Duration = Duration::from_secs(60);
/// Окно ожидания восстановления соединения при обрыве во время активной передачи.
pub const RECONNECT_GRACE_WINDOW: Duration = Duration::from_secs(25);
/// Задержка перед автоматическим запросом re-punch через signaling при разрыве связи.
const REPUNCH_TRIGGER_DELAY: Duration = Duration::from_secs(4);
/// Максимальное количество автоматических повторов сетевого запроса при временном сбое.
const MAX_TRANSIENT_REQUEST_RETRIES: u8 = 4;
/// Ступенчатые задержки (мс) перед повтором сетевого запроса при сохраняющемся подключении.
const TRANSIENT_RETRY_BACKOFF_MS: [u64; MAX_TRANSIENT_REQUEST_RETRIES as usize] =
    [250, 750, 1500, 3000];
/// Минимальный интервал публикации снимков прогресса во время потоковой передачи чанков.
const PROGRESS_SNAPSHOT_MIN_INTERVAL: Duration = Duration::from_millis(80);
/// Текстовая причина отмены при зависании активной передачи (сохраняет частичный файл `.peerly_part`).
pub(super) const CANCEL_REASON_STALLED: &str = "Transfer stalled (inactivity timeout)";
/// Текстовая причина отмены при истечении окна переподключения (сохраняет `.peerly_part`).
pub(super) const CANCEL_REASON_RECONNECT_EXPIRED: &str = "Reconnect grace window expired";

/// Параметры запуска главного цикла сетевого и прикладного ядра.
pub struct CoreRunOptions {
    pub app_dir: PathBuf,
    pub default_download_dir: PathBuf,
    pub config_store: Option<ConfigStore>,
    pub initial_notice: Option<String>,
    pub signaling_keypair: Option<libp2p::identity::Keypair>,
    pub offer_timeout: Duration,
    pub reconnect_window: Duration,
    pub enable_upnp: bool,
}

impl CoreRunOptions {
    /// Создаёт базовые параметры запуска только с каталогом загрузок и стандартным таймаутом.
    #[cfg(test)]
    pub fn for_download_dir(default_download_dir: PathBuf) -> Self {
        Self {
            app_dir: default_download_dir.clone(),
            default_download_dir,
            config_store: None,
            initial_notice: None,
            signaling_keypair: None,
            offer_timeout: REQUEST_TIMEOUT,
            reconnect_window: RECONNECT_GRACE_WINDOW,
            enable_upnp: false,
        }
    }
}

/// Действие протокола передачи, которое можно безопасно повторить после временного сбоя.
#[derive(Debug, Clone, Copy)]
enum RetryAction {
    StartTransfer,
    GetChunk { file_index: u32, chunk_index: u64 },
    Complete,
}

/// Контекст сохранения обновлённой конфигурации.
struct ConfigUpdatedData {
    store: ConfigStore,
    saved: Config,
    result: Result<(), String>,
}

/// Контекст подготовки временного файла приёма.
struct TempPreparedData {
    transfer_id: Uuid,
    inbound_id: InboundRequestId,
    offer: PendingOffer,
    destination_dir: PathBuf,
    chunk_size: u64,
    first_chunker: Option<(u32, ChunkFile)>,
    resume_states: Vec<FileResumeState>,
    result: Result<(), String>,
    is_destination_exists: bool,
}

/// События завершения фоновых дисковых/хэширующих задач.
enum IoEvent {
    BatchOfferPrepared {
        transfer_id: Uuid,
        result: Result<PreparedBatch, String>,
    },
    TempPrepared(Box<TempPreparedData>),
    NextFilePrepared {
        transfer_id: Uuid,
        file_index: u32,
        chunker: ChunkFile,
        result: Result<(), String>,
    },
    ChunkRead {
        transfer_id: Uuid,
        file_index: u32,
        chunk_index: u64,
        channel: ResponseChannel<Response>,
        result: Result<Vec<u8>, String>,
    },
    ChunkWritten {
        transfer_id: Uuid,
        file_index: u32,
        chunk_index: u64,
        chunk_len: u64,
        chunker: ChunkFile,
        result: Result<(), String>,
    },
    TransferFinalized {
        transfer_id: Uuid,
        file_index: u32,
        chunker: ChunkFile,
        result: Result<(), String>,
        corrupt_partial: bool,
    },
    ConfigUpdated(Box<ConfigUpdatedData>),
    HistorySaved(Result<(), String>),
    ExecutePunch {
        peer_id: PeerId,
        candidates: Vec<Multiaddr>,
    },
    RetryTransferRequest {
        transfer_id: Uuid,
        action: RetryAction,
    },
}

/// Источник подтверждения внешнего адреса узла.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExternalAddrSources {
    from_upnp: bool,
    from_swarm: bool,
}

struct CoreState {
    swarm: Swarm<PeerlyBehaviour>,
    catalog: PeerCatalog,
    connected_peers: HashMap<PeerId, Multiaddr>,
    last_peer_addrs: HashMap<PeerId, Vec<Multiaddr>>,
    signaling_peers: HashMap<PeerId, Vec<Multiaddr>>,
    listen_addresses: Vec<Multiaddr>,
    confirmed_external_addresses: Vec<Multiaddr>,
    confirmed_external_sources: HashMap<Multiaddr, ExternalAddrSources>,
    candidate_external_addresses: Vec<Multiaddr>,
    observed_public_ip: Option<IpAddr>,
    udp_port_preserved: Option<bool>,
    nat_status: NatStatus,
    last_published_candidates: Vec<String>,
    dispatcher: RequestDispatcher,
    session: Option<ActiveSession>,
    chunker: Option<(u32, ChunkFile)>,
    pending_offer_id: Option<InboundRequestId>,
    pending_temp_prep: Option<(Uuid, InboundRequestId)>,
    pending_offered_max_chunk: u64,
    app_dir: PathBuf,
    default_download_dir: PathBuf,
    active_config: Config,
    config_store: Option<ConfigStore>,
    in_flight_config: Option<Config>,
    pending_config_update: Option<Config>,
    history: Vec<TransferHistoryEntry>,
    recorded_transfer_id: Option<Uuid>,
    pending_history_save: Option<Vec<TransferHistoryEntry>>,
    offer_deadline: Option<Instant>,
    offer_timeout: Duration,
    activity_deadline: Option<Instant>,
    activity_timeout: Duration,
    reconnect_deadline: Option<Instant>,
    repunch_deadline: Option<Instant>,
    reconnect_window: Duration,
    last_progress_snapshot_at: Option<Instant>,
    signaling_status: SignalingStatus,
    signaling_tx: mpsc::Sender<SignalingCommand>,
    upnp_tx: Option<watch::Sender<Vec<Multiaddr>>>,
    last_notice: Option<String>,
    last_notice_seq: u64,
    settings_save_seq: u64,
    snapshots_tx: watch::Sender<AppSnapshot>,
    io_tx: mpsc::Sender<IoEvent>,
    transient_retry_count: u8,
    config_save_in_flight: bool,
    history_save_in_flight: bool,
    last_notice_critical: bool,
    tun_detected: bool,
}

impl CoreState {
    fn new(
        swarm: Swarm<PeerlyBehaviour>,
        snapshots_tx: watch::Sender<AppSnapshot>,
        io_tx: mpsc::Sender<IoEvent>,
        signaling_tx: mpsc::Sender<SignalingCommand>,
        options: CoreRunOptions,
    ) -> Self {
        let local_peer_id = *swarm.local_peer_id();
        let active_config = options
            .config_store
            .as_ref()
            .map(ConfigStore::current)
            .unwrap_or_default();
        let initial_signaling = if active_config
            .network
            .signaling_url
            .as_deref()
            .is_some_and(|u| !u.trim().is_empty())
        {
            SignalingStatus::Connecting
        } else {
            SignalingStatus::Disabled
        };
        let has_initial_notice = options.initial_notice.is_some();
        Self {
            swarm,
            catalog: PeerCatalog::new(local_peer_id),
            connected_peers: HashMap::new(),
            last_peer_addrs: HashMap::new(),
            signaling_peers: HashMap::new(),
            listen_addresses: Vec::new(),
            confirmed_external_addresses: Vec::new(),
            confirmed_external_sources: HashMap::new(),
            candidate_external_addresses: Vec::new(),
            observed_public_ip: None,
            udp_port_preserved: None,
            nat_status: NatStatus::Unknown,
            last_published_candidates: Vec::new(),
            dispatcher: RequestDispatcher::new(),
            session: None,
            chunker: None,
            pending_offer_id: None,
            pending_temp_prep: None,
            pending_offered_max_chunk: 0,
            app_dir: options.app_dir,
            default_download_dir: options.default_download_dir,
            active_config,
            config_store: options.config_store,
            in_flight_config: None,
            pending_config_update: None,
            history: Vec::new(),
            recorded_transfer_id: None,
            pending_history_save: None,
            offer_deadline: None,
            offer_timeout: options.offer_timeout,
            activity_deadline: None,
            activity_timeout: ACTIVE_TRANSFER_STALL_TIMEOUT,
            reconnect_deadline: None,
            repunch_deadline: None,
            reconnect_window: options.reconnect_window,
            last_progress_snapshot_at: None,
            signaling_status: initial_signaling,
            signaling_tx,
            upnp_tx: None,
            last_notice: options.initial_notice,
            last_notice_seq: u64::from(has_initial_notice),
            settings_save_seq: 0,
            snapshots_tx,
            io_tx,
            transient_retry_count: 0,
            config_save_in_flight: false,
            history_save_in_flight: false,
            last_notice_critical: has_initial_notice,
            tun_detected: false,
        }
    }

    fn set_info_notice(&mut self, text: impl Into<String>) {
        self.last_notice = Some(text.into());
        self.last_notice_seq = self.last_notice_seq.wrapping_add(1);
        self.last_notice_critical = false;
    }

    fn set_critical_notice(&mut self, text: impl Into<String>) {
        self.last_notice = Some(text.into());
        self.last_notice_seq = self.last_notice_seq.wrapping_add(1);
        self.last_notice_critical = true;
    }

    fn clear_notice(&mut self) {
        self.last_notice = None;
        self.last_notice_critical = false;
    }

    fn record_terminal_session_if_needed(&mut self) {
        let Some(session) = self.session.as_ref() else {
            return;
        };
        if !session.is_terminal() {
            return;
        }
        let status = session.to_status_view();
        if self.recorded_transfer_id == Some(status.transfer_id) {
            return;
        }
        self.recorded_transfer_id = Some(status.transfer_id);

        // Локальная ошибка подготовки исходящей передачи (до отправки предложения в сеть) не попадает в историю.
        if matches!(status.direction, TransferDirection::Outgoing) && status.entries.is_empty() {
            return;
        }

        let (outcome, error_reason) = match status.stage {
            TransferStage::Completed => (TransferHistoryOutcome::Completed, None),
            TransferStage::Cancelled => (TransferHistoryOutcome::Cancelled, None),
            TransferStage::Failed(reason) => (TransferHistoryOutcome::Failed, Some(reason)),
            _ => return,
        };

        let history_limit = self.active_config.general.history_limit;
        push_history_entry(
            &mut self.history,
            TransferHistoryEntry {
                timestamp_unix_secs: current_unix_secs(),
                total_bytes: status.total_bytes,
                transferred_bytes: status.bytes_transferred,
                duration_ms: status.duration_ms,
                transfer_id: status.transfer_id,
                peer_id: status.peer_id.to_string(),
                file_name: status.file_name,
                error_reason,
                outcome,
                direction: status.direction,
            },
            history_limit,
        );
        self.spawn_save_history();
    }

    fn apply_history_limit(&mut self) {
        if trim_history_entries(&mut self.history, self.active_config.general.history_limit) {
            self.spawn_save_history();
        }
    }

    fn spawn_save_history(&mut self) {
        if self.history_save_in_flight {
            self.pending_history_save = Some(self.history.clone());
            return;
        }
        self.history_save_in_flight = true;
        let path = self.app_dir.join(HISTORY_FILE_NAME);
        let entries = self.history.clone();
        let history_limit = self.active_config.general.history_limit;
        let io_tx = self.io_tx.clone();
        tokio::spawn(async move {
            let result = save_history(&path, &entries, history_limit)
                .await
                .map_err(|err| err.to_string());
            let _ = io_tx.send(IoEvent::HistorySaved(result)).await;
        });
    }

    fn publish_snapshot(&mut self) {
        self.record_terminal_session_if_needed();
        let snapshot = AppSnapshot {
            local_peer_id: *self.swarm.local_peer_id(),
            listen_addresses: self.listen_addresses.clone(),
            external_addresses: self.collect_snapshot_external_addresses(),
            nat_status: self.nat_status,
            peers: AppSnapshot::collect_peers_with_sources(
                &self.catalog,
                &self.connected_peers,
                &self.signaling_peers,
            ),
            pending_offer: self
                .session
                .as_ref()
                .and_then(ActiveSession::to_pending_offer_view),
            active_transfer: self.session.as_ref().map(ActiveSession::to_status_view),
            default_download_dir: self.default_download_dir.clone(),
            active_config: self.active_config.clone(),
            history: self.history.clone(),
            signaling: self.signaling_status.clone(),
            last_notice: self.last_notice.clone(),
            last_notice_seq: self.last_notice_seq,
            settings_save_seq: self.settings_save_seq,
            last_notice_critical: self.last_notice_critical,
            tun_detected: self.tun_detected,
        };
        self.last_progress_snapshot_at = Some(Instant::now());
        self.snapshots_tx.send_replace(snapshot);
    }

    /// Публикует снимок прогресса чанков не чаще `PROGRESS_SNAPSHOT_MIN_INTERVAL`, но всегда при `force`.
    fn publish_progress_snapshot(&mut self, force: bool) {
        let is_streaming = self
            .session
            .as_ref()
            .is_some_and(|s| s.stage() == TransferStage::Transferring);
        if !force
            && is_streaming
            && let Some(last_at) = self.last_progress_snapshot_at
            && last_at.elapsed() < PROGRESS_SNAPSHOT_MIN_INTERVAL
        {
            return;
        }
        self.publish_snapshot();
    }

    fn with_local_peer_suffix(&self, addr: &Multiaddr) -> Multiaddr {
        let local_peer = *self.swarm.local_peer_id();
        if matches!(addr.iter().last(), Some(Protocol::P2p(_))) {
            addr.clone()
        } else {
            addr.clone().with(Protocol::P2p(local_peer))
        }
    }

    /// Возвращает уникальные публичные адреса узла (подтверждённые UPnP/Identify + синтезированные от signaling).
    fn collect_snapshot_external_addresses(&self) -> Vec<Multiaddr> {
        let mut out: Vec<Multiaddr> = Vec::new();
        let mut push_unique = |addr: &Multiaddr| {
            if addr.iter().any(|p| matches!(p, Protocol::P2pCircuit))
                || !signaling::is_public_multiaddr(addr)
            {
                return;
            }
            let full = self.with_local_peer_suffix(addr);
            if !out.contains(&full) {
                out.push(full);
            }
        };

        for addr in &self.confirmed_external_addresses {
            push_unique(addr);
        }
        if let Some(ip) = self.observed_public_ip {
            for addr in signaling::synthesize_observed_public_addrs(&self.listen_addresses, ip) {
                push_unique(&addr);
            }
        }
        out
    }

    fn recompute_nat_status(&mut self) {
        let has_confirmed_public = self
            .confirmed_external_addresses
            .iter()
            .any(signaling::is_public_multiaddr);
        self.nat_status = if has_confirmed_public {
            NatStatus::DirectExternal
        } else {
            match self.udp_port_preserved {
                Some(false) => NatStatus::PortRewriting,
                Some(true) => NatStatus::PortPreserving,
                None => NatStatus::Unknown,
            }
        };
    }

    /// Убирает суффикс `/p2p/<local_peer_id>` для канонической дедупликации адресов узла.
    fn strip_local_peer_suffix(&self, addr: &Multiaddr) -> Multiaddr {
        let local_peer = *self.swarm.local_peer_id();
        let mut out = Multiaddr::empty();
        for proto in addr.iter() {
            match proto {
                Protocol::P2p(id) if id == local_peer => continue,
                other => out.push(other),
            }
        }
        out
    }

    fn push_upnp_mappings(&self) {
        let Some(upnp_tx) = self.upnp_tx.as_ref() else {
            return;
        };
        if upnp_tx.send(self.listen_addresses.clone()).is_err() {
            tracing::debug!("UPnP worker watch channel closed");
        }
    }

    fn handle_upnp_event(&mut self, event: UpnpEvent) {
        match event {
            UpnpEvent::Mapped {
                local_addr,
                external_addr,
            } => {
                tracing::info!(%local_addr, %external_addr, "UPnP mapped external address");
                self.swarm.add_external_address(external_addr.clone());
                self.add_confirmed_external_addr_from(external_addr, true);
            }
            UpnpEvent::Removed { external_addr } => {
                tracing::info!(%external_addr, "UPnP external address removed");
                let key = self.strip_local_peer_suffix(&external_addr);
                let mut should_remove = false;
                if let Some(sources) = self.confirmed_external_sources.get_mut(&key) {
                    sources.from_upnp = false;
                    if !sources.from_swarm {
                        should_remove = true;
                    }
                }
                if should_remove {
                    self.confirmed_external_sources.remove(&key);
                    self.confirmed_external_addresses.retain(|a| a != &key);
                    self.recompute_nat_status();
                    self.push_signaling_candidates();
                    self.publish_snapshot();
                }
            }
            UpnpEvent::GatewayNotFound => {
                tracing::info!(
                    "UPnP IGD gateway not found on LAN interfaces (manual port forwarding or NAT punch required)"
                );
            }
            UpnpEvent::NonRoutableGateway { ip } => {
                tracing::warn!(
                    %ip,
                    "UPnP gateway has non-routable external address (possible double NAT / CGNAT)"
                );
            }
        }
    }

    fn push_signaling_candidates(&mut self) {
        let candidates = signaling::build_candidates_list(
            *self.swarm.local_peer_id(),
            &self.confirmed_external_addresses,
            self.observed_public_ip,
            &self.candidate_external_addresses,
            &self.listen_addresses,
        );
        let changed = candidates != self.last_published_candidates;
        if let Err(err) = self
            .signaling_tx
            .try_send(SignalingCommand::UpdateCandidates(candidates.clone()))
        {
            tracing::debug!(%err, "Failed to enqueue signaling candidate update");
            return;
        }
        if changed {
            tracing::info!(
                count = candidates.len(),
                nat_status = ?self.nat_status,
                ?candidates,
                "Updated signaling candidates"
            );
            self.last_published_candidates = candidates;
        }
    }

    fn is_valid_external_addr(addr: &Multiaddr) -> bool {
        !addr.iter().any(|p| match p {
            Protocol::P2pCircuit => true,
            Protocol::Ip4(ip) => {
                ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() || ip.is_broadcast()
            }
            Protocol::Ip6(ip) => ip.is_unspecified() || ip.is_loopback() || ip.is_multicast(),
            _ => false,
        })
    }

    fn add_confirmed_external_addr(&mut self, addr: Multiaddr) {
        self.add_confirmed_external_addr_from(addr, false);
    }

    fn add_confirmed_external_addr_from(&mut self, addr: Multiaddr, from_upnp: bool) {
        if !Self::is_valid_external_addr(&addr) {
            return;
        }
        let canonical = self.strip_local_peer_suffix(&addr);
        if canonical.is_empty() {
            return;
        }
        let entry = self
            .confirmed_external_sources
            .entry(canonical.clone())
            .or_insert(ExternalAddrSources {
                from_upnp: false,
                from_swarm: false,
            });
        if from_upnp {
            entry.from_upnp = true;
        } else {
            entry.from_swarm = true;
        }
        self.candidate_external_addresses
            .retain(|a| a != &canonical);
        if !self.confirmed_external_addresses.contains(&canonical) {
            self.confirmed_external_addresses.push(canonical);
            self.recompute_nat_status();
            self.push_signaling_candidates();
            self.publish_snapshot();
        }
    }

    fn add_candidate_external_addr(&mut self, addr: Multiaddr) {
        if !Self::is_valid_external_addr(&addr) {
            return;
        }
        let canonical = self.strip_local_peer_suffix(&addr);
        if canonical.is_empty()
            || self.confirmed_external_addresses.contains(&canonical)
            || self.candidate_external_addresses.contains(&canonical)
        {
            return;
        }
        if self.candidate_external_addresses.len() >= MAX_CANDIDATE_EXTERNAL_ADDRS {
            self.candidate_external_addresses.remove(0);
        }
        self.candidate_external_addresses.push(canonical);
        self.push_signaling_candidates();
    }

    fn send_response(&mut self, channel: ResponseChannel<Response>, response: Response) {
        if self
            .swarm
            .behaviour_mut()
            .messages
            .send_response(channel, response)
            .is_err()
        {
            tracing::warn!("Failed to send response: channel is closed or timed out");
        }
    }

    fn discard_temp_chunker(chunker: ChunkFile) {
        tokio::spawn(async move {
            if let Err(err) = chunker.discard_temp().await {
                tracing::warn!(%err, "Failed to discard temporary .peerly_part file");
            }
        });
    }

    fn take_discardable_temp_chunker(&mut self) -> Option<ChunkFile> {
        let should_discard = matches!(
            &self.session,
            Some(ActiveSession::Incoming(incoming)) if !matches!(
                incoming.stage(),
                TransferStage::Completed
            )
        );

        if should_discard {
            self.chunker.take().map(|(_, chunker)| chunker)
        } else {
            None
        }
    }

    fn discard_incoming_temp_if_needed(&mut self) {
        if let Some(chunker) = self.take_discardable_temp_chunker() {
            Self::discard_temp_chunker(chunker);
        }
    }

    /// Асинхронно сбрасывает буферы и освобождает файловые дескрипторы чанкера.
    pub(super) fn release_chunker_async(chunker: ChunkFile) {
        tokio::spawn(async move {
            chunker.flush_and_release().await;
        });
    }

    /// Закрывает открытые файловые дескрипторы, сохраняя `.peerly_part` и `.peerly_meta` для докачки.
    fn release_chunker_keeping_partial(&mut self) {
        if let Some((_, chunker)) = self.chunker.take() {
            Self::release_chunker_async(chunker);
        }
    }

    fn arm_offer_deadline(&mut self) {
        self.offer_deadline = Some(Instant::now() + self.offer_timeout);
    }

    fn arm_activity_deadline(&mut self) {
        self.activity_deadline = Some(Instant::now() + self.activity_timeout);
    }

    fn next_deadline(&self) -> Option<Instant> {
        [
            self.offer_deadline,
            self.activity_deadline,
            self.reconnect_deadline,
            self.repunch_deadline,
        ]
        .into_iter()
        .flatten()
        .min()
    }

    fn handle_timeout(&mut self) {
        let now = Instant::now();
        if self.offer_deadline.is_some_and(|deadline| deadline <= now) {
            self.handle_offer_timeout();
        }
        if self
            .repunch_deadline
            .is_some_and(|deadline| deadline <= now)
        {
            self.handle_repunch_timeout();
        }
        if self
            .reconnect_deadline
            .is_some_and(|deadline| deadline <= now)
        {
            self.handle_reconnect_timeout();
        }
        if self
            .activity_deadline
            .is_some_and(|deadline| deadline <= now)
        {
            self.handle_activity_stall_timeout();
        }
    }

    fn reset_transient_offer_state(&mut self) {
        self.pending_offer_id = None;
        self.pending_temp_prep = None;
        self.pending_offered_max_chunk = 0;
        self.offer_deadline = None;
        self.activity_deadline = None;
        self.reconnect_deadline = None;
        self.repunch_deadline = None;
        self.transient_retry_count = 0;
        self.dispatcher.clear();
    }

    /// Сохраняет известный прямой адрес пира для резервного авто-redial при переподключении.
    fn remember_peer_addr(&mut self, peer_id: PeerId, addr: Multiaddr) {
        if addr.iter().any(|p| matches!(p, Protocol::P2pCircuit)) {
            return;
        }
        let full_addr = if matches!(addr.iter().last(), Some(Protocol::P2p(_))) {
            addr
        } else {
            addr.with(Protocol::P2p(peer_id))
        };
        if validate_direct_peer_address(&full_addr).is_err() {
            return;
        }
        let list = self.last_peer_addrs.entry(peer_id).or_default();
        list.retain(|existing| existing != &full_addr);
        list.insert(0, full_addr);
        list.truncate(8);
    }

    /// Собирает дедуплицированный список прямых адресов пира для отправки запросов или авто-dial.
    fn collect_dial_addresses(&self, peer_id: PeerId) -> Vec<Multiaddr> {
        let mut addresses: Vec<Multiaddr> = Vec::new();
        let mut push_unique = |raw: &Multiaddr| {
            let full_addr = if matches!(raw.iter().last(), Some(Protocol::P2p(_))) {
                raw.clone()
            } else {
                raw.clone().with(Protocol::P2p(peer_id))
            };
            if validate_direct_peer_address(&full_addr).is_ok() && !addresses.contains(&full_addr) {
                addresses.push(full_addr);
            }
        };

        if let Some(connected_addr) = self.connected_peers.get(&peer_id) {
            push_unique(connected_addr);
        }
        if let Some(recent) = self.last_peer_addrs.get(&peer_id) {
            for addr in recent {
                push_unique(addr);
            }
        }
        if let Some(sig_addrs) = self.signaling_peers.get(&peer_id) {
            for addr in sig_addrs {
                push_unique(addr);
            }
        }
        if let Some(catalog_addrs) = self.catalog.peers().get(&peer_id) {
            for addr in catalog_addrs {
                push_unique(addr);
            }
        }
        addresses
    }

    /// Инициирует авто-dial по известным/резервным адресам пира в рамках окна переподключения.
    fn attempt_reconnect_dial(&mut self, peer_id: PeerId) {
        if self.swarm.is_connected(&peer_id) {
            return;
        }
        let dial_addrs = self.collect_dial_addresses(peer_id);
        if dial_addrs.is_empty() {
            tracing::debug!(%peer_id, "No cached dial addresses available for auto-redial");
            return;
        }
        tracing::info!(%peer_id, addr_count = dial_addrs.len(), "Dialing peer to restore connection");
        // При немедленном реконнекте используем новый эфемерный порт, чтобы не попасть в коллизию TIME_WAIT по прежней 4-tuple TCP.
        let opts = DialOpts::peer_id(peer_id)
            .allocate_new_port()
            .addresses(dial_addrs)
            .build();
        match self.swarm.dial(opts) {
            Ok(()) => {}
            Err(DialError::DialPeerConditionFalse(condition)) => {
                tracing::warn!(%peer_id, ?condition, "Skipped reconnect dial due to peer condition");
            }
            Err(err) => {
                tracing::warn!(%peer_id, %err, "Reconnect dial failed");
            }
        }
    }

    /// Переводит активную пост-согласованную передачу во временный статус переподключения.
    pub(super) fn enter_reconnecting_mode(
        &mut self,
        peer_id: PeerId,
        transfer_id: Uuid,
        reason: &str,
    ) {
        let can_enter = self.session.as_ref().is_some_and(|session| {
            session.transfer_id() == transfer_id
                && session.peer_id() == peer_id
                && session.is_post_decision_active()
                && !session.is_reconnecting()
        });
        if !can_enter {
            return;
        }

        if let Some(session) = self.session.as_mut() {
            session.set_reconnecting(true);
        }
        self.reconnect_deadline = Some(Instant::now() + self.reconnect_window);
        if matches!(self.signaling_status, SignalingStatus::Registered { .. }) {
            self.repunch_deadline = Some(Instant::now() + REPUNCH_TRIGGER_DELAY);
        }
        tracing::warn!(
            %peer_id,
            %transfer_id,
            reason,
            grace_secs = self.reconnect_window.as_secs(),
            "Connection dropped during active transfer; entering Reconnecting grace window"
        );
        self.attempt_reconnect_dial(peer_id);
        self.set_info_notice("Соединение прервано, пробуем восстановить...");
        self.publish_snapshot();
    }

    /// Отправляет сетевой запрос протокола передачи и регистрирует его в диспетчере.
    pub(super) fn send_retry_request(
        &mut self,
        peer_id: PeerId,
        transfer_id: Uuid,
        action: RetryAction,
    ) {
        let (request, pending) = match action {
            RetryAction::StartTransfer => (
                Request::StartTransfer { transfer_id },
                PendingRequest::StartTransfer {
                    peer: peer_id,
                    transfer_id,
                },
            ),
            RetryAction::GetChunk {
                file_index,
                chunk_index,
            } => (
                Request::GetChunk(ChunkRequest {
                    transfer_id,
                    file_index,
                    chunk_index,
                }),
                PendingRequest::GetChunk {
                    peer: peer_id,
                    transfer_id,
                    file_index,
                    chunk_index,
                },
            ),
            RetryAction::Complete => (
                Request::Complete { transfer_id },
                PendingRequest::Complete {
                    peer: peer_id,
                    transfer_id,
                },
            ),
        };
        let req_id = self
            .swarm
            .behaviour_mut()
            .messages
            .send_request(&peer_id, request);
        self.dispatcher.store_outbound(req_id, pending);
        self.arm_activity_deadline();
    }

    /// Выполняет очередной шаг входящей передачи (запрос чанка или финализация файла).
    pub(super) fn execute_incoming_step(
        &mut self,
        transfer_id: Uuid,
        peer_id: PeerId,
        step: IncomingStep,
    ) {
        match step {
            IncomingStep::RequestChunk {
                file_index,
                chunk_index,
            } => {
                self.send_retry_request(
                    peer_id,
                    transfer_id,
                    RetryAction::GetChunk {
                        file_index,
                        chunk_index,
                    },
                );
            }
            IncomingStep::FinalizeFile { file_index } => {
                self.spawn_finalize_transfer(transfer_id, file_index);
            }
            IncomingStep::CompleteBatch => {
                self.send_retry_request(peer_id, transfer_id, RetryAction::Complete);
            }
        }
    }

    /// Возобновляет передачу после восстановления соединения с пиром.
    pub(super) fn resume_active_session_on_connect(&mut self, peer_id: PeerId) -> bool {
        let Some(session) = self.session.as_mut() else {
            return false;
        };
        if session.peer_id() != peer_id || !session.is_reconnecting() {
            return false;
        }

        let transfer_id = session.transfer_id();
        session.set_reconnecting(false);

        let followup = if self.dispatcher.has_outbound_for(transfer_id) {
            None
        } else {
            match session {
                ActiveSession::Outgoing(outgoing) => {
                    outgoing.is_starting().then_some(RetryAction::StartTransfer)
                }
                ActiveSession::Incoming(incoming) => {
                    incoming.resume_action().map(|action| match action {
                        IncomingResumeAction::RequestChunk {
                            file_index,
                            chunk_index,
                        } => RetryAction::GetChunk {
                            file_index,
                            chunk_index,
                        },
                        IncomingResumeAction::SendComplete => RetryAction::Complete,
                    })
                }
            }
        };

        self.reconnect_deadline = None;
        self.repunch_deadline = None;
        self.transient_retry_count = 0;
        self.arm_activity_deadline();
        self.clear_notice();
        tracing::info!(
            %peer_id,
            %transfer_id,
            ?followup,
            "Connection restored; resuming active transfer"
        );
        if let Some(action) = followup {
            self.send_retry_request(peer_id, transfer_id, action);
        }
        self.publish_snapshot();
        true
    }

    /// Планирует отложенный повтор запроса при кратковременном сбое на открытом соединении.
    pub(super) fn schedule_transient_retry(
        &mut self,
        peer_id: PeerId,
        transfer_id: Uuid,
        action: RetryAction,
        reason: &str,
    ) -> bool {
        let idx = usize::from(self.transient_retry_count);
        let Some(&delay_ms) = TRANSIENT_RETRY_BACKOFF_MS.get(idx) else {
            return false;
        };
        self.transient_retry_count = self.transient_retry_count.saturating_add(1);
        tracing::warn!(
            %peer_id,
            %transfer_id,
            ?action,
            attempt = self.transient_retry_count,
            delay_ms,
            reason,
            "Scheduling retry after transient outbound failure"
        );
        let io_tx = self.io_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            let _ = io_tx
                .send(IoEvent::RetryTransferRequest {
                    transfer_id,
                    action,
                })
                .await;
        });
        true
    }

    fn handle_repunch_timeout(&mut self) {
        self.repunch_deadline = None;
        let Some(session) = self.session.as_ref() else {
            return;
        };
        if !session.is_reconnecting()
            || !matches!(self.signaling_status, SignalingStatus::Registered { .. })
        {
            return;
        }
        let peer_id = session.peer_id();
        let transfer_id = session.transfer_id();
        tracing::info!(
            %peer_id,
            %transfer_id,
            "Requesting fallback signaling re-punch for reconnecting peer"
        );
        if let Err(err) = self
            .signaling_tx
            .try_send(SignalingCommand::RepunchByPeerId {
                target_peer_id: peer_id.to_string(),
            })
        {
            tracing::warn!(%err, %peer_id, "Failed to send RepunchByPeerId command");
        }
    }

    fn handle_reconnect_timeout(&mut self) {
        self.reconnect_deadline = None;
        self.repunch_deadline = None;
        let Some(session) = self.session.as_ref() else {
            return;
        };
        if !session.is_reconnecting() {
            return;
        }
        let peer_id = session.peer_id();
        let transfer_id = session.transfer_id();
        tracing::warn!(%peer_id, %transfer_id, "Reconnect grace window expired; failing transfer");
        self.fail_active_session("Соединение не восстановлено".into());
        self.send_cancel_request(peer_id, transfer_id, CANCEL_REASON_RECONNECT_EXPIRED);
    }

    fn fail_active_session(&mut self, reason: String) {
        if let Some(session) = self.session.as_mut() {
            session.fail(reason.clone());
        }
        self.set_critical_notice(reason);
        self.release_chunker_keeping_partial();
        self.reset_transient_offer_state();
        self.publish_snapshot();
    }

    fn send_cancel_request(&mut self, peer_id: PeerId, transfer_id: Uuid, reason: &str) {
        let req_id = self.swarm.behaviour_mut().messages.send_request(
            &peer_id,
            Request::Cancel {
                transfer_id,
                reason: reason.to_string(),
            },
        );
        self.dispatcher.store_outbound(
            req_id,
            PendingRequest::Cancel {
                peer: peer_id,
                transfer_id,
            },
        );
    }

    fn handle_offer_timeout(&mut self) {
        self.offer_deadline = None;
        let Some(session) = self.session.as_ref() else {
            return;
        };
        if session.is_terminal() || session.stage() != TransferStage::WaitingDecision {
            return;
        }

        let transfer_id = session.transfer_id();
        let peer_id = session.peer_id();
        if let Some(inbound_id) = self.pending_offer_id.take()
            && let Some(offer) = self.dispatcher.take_offer(&inbound_id)
        {
            if offer.channel.is_open() {
                self.send_response(
                    offer.channel,
                    Response::OfferDecision(FileOfferResponse::Reject {
                        reason: "Offer timed out waiting for decision".into(),
                    }),
                );
            }
            self.fail_active_session("Время ожидания истекло".into());
            return;
        }

        if self
            .pending_temp_prep
            .as_ref()
            .is_some_and(|(tid, _)| *tid == transfer_id)
        {
            // Фоновая подготовка файла ещё идёт; переводим сессию в Failed — канал закроет handle_io_temp_prepared.
            self.fail_active_session("Время ожидания истекло".into());
            return;
        }

        if matches!(session, ActiveSession::Outgoing(_)) {
            self.reset_transient_offer_state();
            self.send_cancel_request(peer_id, transfer_id, "Offer timed out");
            if let Some(session) = self.session.as_mut() {
                session.fail("Время ожидания истекло".into());
            }
            self.set_critical_notice("Время ожидания истекло");
            self.publish_snapshot();
        }
    }

    fn handle_activity_stall_timeout(&mut self) {
        self.activity_deadline = None;
        let Some(session) = self.session.as_ref() else {
            return;
        };
        if session.is_terminal() || session.stage() == TransferStage::WaitingDecision {
            return;
        }

        let transfer_id = session.transfer_id();
        let peer_id = session.peer_id();
        tracing::warn!(%peer_id, %transfer_id, "Active transfer stalled; timing out");
        self.fail_active_session("Передача зависла: нет активности 60 секунд".into());
        self.send_cancel_request(peer_id, transfer_id, CANCEL_REASON_STALLED);
    }
}

/// Запускает главный цикл сетевого и прикладного ядра с `ConfigStore` и настраиваемыми таймаутами.
pub async fn run_with_options(
    swarm: Swarm<PeerlyBehaviour>,
    mut commands_rx: mpsc::Receiver<AppCommand>,
    snapshots_tx: watch::Sender<AppSnapshot>,
    options: CoreRunOptions,
) {
    let (io_tx, mut io_rx) = mpsc::channel(IO_EVENT_CAPACITY);
    let (sig_cmd_tx, sig_cmd_rx) = mpsc::channel(SIGNALING_CHANNEL_CAPACITY);
    let (sig_evt_tx, sig_evt_rx) = mpsc::channel(SIGNALING_CHANNEL_CAPACITY);
    let (upnp_evt_tx, upnp_evt_rx) = mpsc::channel(UPNP_CHANNEL_CAPACITY);
    let enable_upnp = options.enable_upnp;

    let signaling_keypair = options
        .signaling_keypair
        .clone()
        .unwrap_or_else(libp2p::identity::Keypair::generate_ed25519);
    let history_path = options.app_dir.join(HISTORY_FILE_NAME);
    let mut state = CoreState::new(swarm, snapshots_tx, io_tx, sig_cmd_tx, options);
    let (upnp_task, mut upnp_evt_rx) = if enable_upnp {
        let (upnp_addrs_tx, upnp_addrs_rx) = watch::channel(Vec::new());
        state.upnp_tx = Some(upnp_addrs_tx);
        (
            Some(tokio::spawn(upnp::run_worker(upnp_addrs_rx, upnp_evt_tx))),
            Some(upnp_evt_rx),
        )
    } else {
        drop(upnp_evt_tx);
        (None, None)
    };
    let mut sig_evt_rx = Some(sig_evt_rx);
    let history_limit = state.active_config.general.history_limit;
    let initial_history = match load_history(&history_path, history_limit).await {
        Ok(entries) => entries,
        Err(err) => {
            tracing::warn!(%err, path = %history_path.display(), "Failed to load transfer history");
            Vec::new()
        }
    };
    state.history = initial_history;
    let sig_url = state.active_config.network.signaling_url.clone();
    let allow_insecure = state.active_config.network.allow_insecure_ws;
    let sig_task = tokio::spawn(signaling::run_client(
        signaling_keypair,
        sig_url,
        allow_insecure,
        Vec::new(),
        sig_cmd_rx,
        sig_evt_tx,
    ));
    state.publish_snapshot();

    loop {
        let next_deadline = state.next_deadline();
        tokio::select! {
            event = state.swarm.next() => {
                match event {
                    Some(swarm_event) => state.handle_swarm_event(swarm_event),
                    None => break,
                }
            }
            command = commands_rx.recv() => {
                match command {
                    Some(cmd) => {
                        if state.handle_command(cmd) {
                            break;
                        }
                    }
                    None => break,
                }
            }
            io_event = io_rx.recv() => {
                if let Some(event) = io_event {
                    state.handle_io_event(event);
                }
            }
            sig_event = async {
                match sig_evt_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match sig_event {
                    Some(event) => state.handle_signaling_event(event),
                    None => sig_evt_rx = None,
                }
            }
            upnp_event = async {
                match upnp_evt_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match upnp_event {
                    Some(event) => state.handle_upnp_event(event),
                    None => upnp_evt_rx = None,
                }
            }
            _ = async {
                match next_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                state.handle_timeout();
            }
        }
    }

    // При завершении работы приложения сбрасываем буферы, сохраняя `.peerly_part` и `.peerly_meta` для докачки.
    if let Some((_, chunker)) = state.chunker.take() {
        chunker.flush_and_release().await;
    }
    let sig_tx = state.signaling_tx.clone();
    // Освобождаем состояние (включая watch::Sender для UPnP) до ожидания фоновых задач,
    // чтобы закрытие каналов гарантированно разблокировало воркеры.
    drop(state);
    if let Some(task) = upnp_task
        && tokio::time::timeout(Duration::from_secs(7), task)
            .await
            .is_err()
    {
        tracing::debug!("Timed out waiting for UPnP worker shutdown");
    }
    if tokio::time::timeout(
        Duration::from_millis(250),
        sig_tx.send(SignalingCommand::Shutdown),
    )
    .await
    .is_err()
    {
        tracing::debug!("Timed out sending shutdown to signaling worker; closing channel");
    }
    drop(sig_tx);
    if let Err(err) = sig_task.await {
        tracing::debug!(%err, "Signaling client task terminated");
    }
}
