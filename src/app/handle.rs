//! Узкий интерфейс взаимодействия интерфейса (GUI/CLI) с сетевым и файловым ядром.

use crate::app::history::TransferHistoryEntry;
use crate::core::toml::config::{
    Config, ConfigError, ContactEntry, FSMode, MAX_CONFIGURABLE_HISTORY_LIMIT, ends_with_peer_id,
    has_relay_component,
};
use crate::errors::{App, PeerlyError};
use crate::network::peer_catalog::PeerCatalog;
use libp2p::{Multiaddr, PeerId, multiaddr::Protocol};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

/// Ёмкость ограниченного канала команд от интерфейса к ядру.
pub const DEFAULT_COMMAND_CAPACITY: usize = 32;

/// Команды, которые пользовательский интерфейс отправляет ядру приложения.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppCommand {
    /// Предложить один файл выбранному пиру из каталога (удобный вариант для тестов).
    #[cfg(test)]
    OfferFile {
        peer_id: PeerId,
        source_path: PathBuf,
    },
    /// Предложить произвольный набор файлов и/или папок выбранному пиру.
    OfferPaths {
        peer_id: PeerId,
        source_paths: Vec<PathBuf>,
    },
    /// Явно принять входящее предложение и сохранить файл в выбранный каталог.
    AcceptOffer {
        transfer_id: Uuid,
        destination_dir: PathBuf,
    },
    /// Отклонить входящее предложение с указанием причины.
    RejectOffer { transfer_id: Uuid, reason: String },
    /// Прервать текущую активную передачу.
    CancelTransfer { transfer_id: Uuid },
    /// Скрыть завершённый/ошибочный статус передачи из UI.
    DismissTransfer,
    /// Установить прямое соединение по явному адресу `/p2p/<PEER_ID>`.
    ConnectPeer { address: Multiaddr },
    /// Найти удалённого пира по временному коду signaling и выполнить синхронный прямой `dial`.
    ConnectByCode { code: String },
    /// Применить изменения из формы настроек поверх текущей конфигурации ядра.
    UpdateSettings(SettingsDraft),
    /// Добавить или сохранить контакт в адресную книгу.
    AddContact(ContactEntry),
    /// Удалить контакт по `PeerId`.
    RemoveContact { peer_id: String },
    /// Сохранить выбранную тему оформления в конфигурации.
    SetTheme(String),
    /// Сохранить выбранную локализацию интерфейса в конфигурации.
    SetLocale(String),
    /// Очистить журнал истории передач.
    ClearHistory,
    /// Корректно завершить цикл ядра при закрытии приложения.
    Shutdown,
}

/// Черновик настроек, передаваемый из интерфейса в ядро для валидации и сохранения.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsDraft {
    pub download_dir: Option<PathBuf>,
    pub theme_name: Option<String>,
    pub locale_name: Option<String>,
    pub history_limit_raw: String,
    pub listen_raw: String,
    pub signaling_raw: String,
    pub chunk_size: u64,
    pub storage_mode: FSMode,
    pub allow_insecure_ws: bool,
}

/// Статус регистрации текущего узла на сервере signaling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalingStatus {
    Disabled,
    Connecting,
    Registered { code: String, encrypted: bool },
    Unavailable(String),
}

/// Оценка типа NAT и внешней достижимости текущего узла.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NatStatus {
    /// Внешний адрес ещё не определялся (нет UPnP и нет ответа от signaling).
    #[default]
    Unknown,
    /// Подтверждён прямой внешний адрес (UPnP или `ExternalAddrConfirmed`).
    DirectExternal,
    /// UDP-зонд показал сохранение номера порта (Cone / port-preserving NAT).
    PortPreserving,
    /// UDP-зонд показал переназначение внешнего порта (возможен Symmetric NAT / CGNAT).
    PortRewriting,
}

/// Источник обнаружения или подключения пира.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerSource {
    Mdns,
    Signaling,
    Direct,
}

/// Информация об обнаруженном или подключённом пире для детерминированного отображения в UI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerInfo {
    pub peer_id: PeerId,
    pub addresses: Vec<Multiaddr>,
    pub source: PeerSource,
    pub is_connected: bool,
}

/// Описатель одного файла для отображения в предложении и отчёте о передаче.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferFileView {
    pub file_size: u64,
    pub relative_path: String,
    pub file_hash_hex: String,
}

/// Метаданные входящего предложения, ожидающего решения пользователя.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingOfferView {
    pub file_size: u64,
    pub transfer_id: Uuid,
    pub peer_id: PeerId,
    pub file_name: String,
    pub entries: Arc<[TransferFileView]>,
}

/// Направление передачи относительно локального узла.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferDirection {
    Outgoing,
    Incoming,
}

/// Наблюдаемый этап активной или недавно завершённой передачи.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransferStage {
    Preparing,
    WaitingDecision,
    Starting,
    Transferring,
    Reconnecting,
    Verifying,
    Completed,
    Cancelled,
    Failed(String),
}

impl TransferStage {
    /// Возвращает `true`, если передача достигла финального состояния.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed(_))
    }
}

/// Снимок состояния активной или терминальной передачи для интерфейса.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferStatusView {
    pub bytes_transferred: u64,
    pub total_bytes: u64,
    pub chunks_done: u64,
    pub total_chunks: u64,
    pub duration_ms: u64,
    pub files_completed: usize,
    pub skipped_files: usize,
    pub resumed_files: usize,
    pub transfer_id: Uuid,
    pub peer_id: PeerId,
    pub file_name: String,
    pub current_file_name: String,
    pub file_hash_hex: Option<String>,
    pub destination_path: Option<PathBuf>,
    pub entries: Arc<[TransferFileView]>,
    pub stage: TransferStage,
    pub direction: TransferDirection,
}

/// Неизменяемый снимок состояния ядра, публикуемый через `watch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppSnapshot {
    pub local_peer_id: PeerId,
    pub listen_addresses: Vec<Multiaddr>,
    pub external_addresses: Vec<Multiaddr>,
    pub peers: Vec<PeerInfo>,
    pub pending_offer: Option<PendingOfferView>,
    pub active_transfer: Option<TransferStatusView>,
    pub default_download_dir: PathBuf,
    pub active_config: Config,
    pub history: Vec<TransferHistoryEntry>,
    pub signaling: SignalingStatus,
    pub last_notice: Option<String>,
    pub last_notice_seq: u64,
    pub settings_save_seq: u64,
    pub nat_status: NatStatus,
    pub last_notice_critical: bool,
    pub tun_detected: bool,
}

impl AppSnapshot {
    /// Создаёт начальный снимок для указанного `PeerId` и каталога загрузок по умолчанию.
    pub fn new(local_peer_id: PeerId, default_download_dir: PathBuf) -> Self {
        Self {
            local_peer_id,
            listen_addresses: Vec::new(),
            external_addresses: Vec::new(),
            nat_status: NatStatus::Unknown,
            peers: Vec::new(),
            pending_offer: None,
            active_transfer: None,
            default_download_dir,
            active_config: Config::default(),
            history: Vec::new(),
            signaling: SignalingStatus::Disabled,
            last_notice: None,
            last_notice_seq: 0,
            settings_save_seq: 0,
            last_notice_critical: false,
            tun_detected: false,
        }
    }

    /// Прикрепляет снимок активной конфигурации к начальному `AppSnapshot`.
    pub fn with_config(mut self, config: Config) -> Self {
        self.active_config = config;
        self
    }

    /// Строит детерминированно отсортированный список пиров из каталога, активных подключений и signaling.
    pub fn collect_peers_with_sources(
        catalog: &PeerCatalog,
        connected: &HashMap<PeerId, Multiaddr>,
        signaling_peers: &HashMap<PeerId, Vec<Multiaddr>>,
    ) -> Vec<PeerInfo> {
        let mut merged: HashMap<PeerId, HashSet<Multiaddr>> = catalog.peers().clone();
        for (peer_id, addr) in connected {
            merged.entry(*peer_id).or_default().insert(addr.clone());
        }
        for (peer_id, addrs) in signaling_peers {
            let entry = merged.entry(*peer_id).or_default();
            for addr in addrs {
                entry.insert(addr.clone());
            }
        }

        let mut peers: Vec<PeerInfo> = merged
            .into_iter()
            .map(|(peer_id, addr_set)| {
                let mut addresses: Vec<Multiaddr> = addr_set.into_iter().collect();
                addresses.sort_by_cached_key(|addr| addr.to_string());
                let is_connected = connected.contains_key(&peer_id);
                let source = if signaling_peers.contains_key(&peer_id) {
                    PeerSource::Signaling
                } else if catalog.peers().contains_key(&peer_id) {
                    PeerSource::Mdns
                } else {
                    PeerSource::Direct
                };
                PeerInfo {
                    peer_id,
                    addresses,
                    source,
                    is_connected,
                }
            })
            .collect();

        // Стабильный порядок по строковому представлению PeerId исключает скачки строк в UI.
        peers.sort_by_cached_key(|info| info.peer_id.to_string());
        peers
    }

    /// Строит детерминированно отсортированный список пиров из каталога и активных подключений.
    #[cfg(test)]
    pub fn collect_peers_with_connected(
        catalog: &PeerCatalog,
        connected: &HashMap<PeerId, Multiaddr>,
    ) -> Vec<PeerInfo> {
        Self::collect_peers_with_sources(catalog, connected, &HashMap::new())
    }

    /// Строит детерминированно отсортированный список пиров из живого каталога.
    #[cfg(test)]
    pub fn collect_peers(catalog: &PeerCatalog) -> Vec<PeerInfo> {
        Self::collect_peers_with_connected(catalog, &HashMap::new())
    }

    /// Обновляет список пиров в снимке по данным `PeerCatalog` и активных подключений.
    #[cfg(test)]
    pub fn sync_peers_with_connected(
        &mut self,
        catalog: &PeerCatalog,
        connected: &HashMap<PeerId, Multiaddr>,
    ) {
        self.peers = Self::collect_peers_with_connected(catalog, connected);
    }

    /// Обновляет список пиров в снимке по данным `PeerCatalog`.
    #[cfg(test)]
    pub fn sync_peers(&mut self, catalog: &PeerCatalog) {
        self.peers = Self::collect_peers(catalog);
    }
}

/// Выбирает каталог загрузок по умолчанию: системный или `<app_dir>/downloads`.
pub fn default_download_dir(app_dir: &Path) -> PathBuf {
    match dirs::download_dir() {
        Some(dir) => dir,
        None => app_dir.join("downloads"),
    }
}

/// Вычисляет эффективный каталог загрузок с учётом пользовательской конфигурации.
pub fn resolve_effective_download_dir(config: &Config, app_dir: &Path) -> PathBuf {
    match &config.general.download_dir {
        Some(dir) if !dir.as_os_str().is_empty() => dir.clone(),
        _ => default_download_dir(app_dir),
    }
}

/// Проверяет, что адрес прямой без relay (`p2p-circuit`), с валидным хостом, и извлекает конечный `PeerId`.
pub fn validate_and_extract_peer_id(address: &Multiaddr) -> Result<PeerId, PeerlyError> {
    if has_relay_component(address) {
        return Err(App::InvalidPeerAddress {
            address: address.to_string(),
            reason: "relay addresses are not supported; use a direct peer address".into(),
        }
        .into());
    }

    let first = address.iter().next();
    let has_valid_host = match first {
        Some(Protocol::Ip4(ip)) => !ip.is_unspecified(),
        Some(Protocol::Ip6(ip)) => !ip.is_unspecified(),
        Some(Protocol::Dns(_) | Protocol::Dns4(_) | Protocol::Dns6(_) | Protocol::Dnsaddr(_)) => {
            true
        }
        _ => false,
    };
    if !has_valid_host {
        return Err(App::InvalidPeerAddress {
            address: address.to_string(),
            reason: "peer address must start with a routable IP or DNS transport".into(),
        }
        .into());
    }

    ends_with_peer_id(address).ok_or_else(|| {
        App::InvalidPeerAddress {
            address: address.to_string(),
            reason: "peer address must end with /p2p/<PEER_ID>".into(),
        }
        .into()
    })
}

/// Проверяет, что адрес является прямым адресом пира без relay (`p2p-circuit`).
pub fn validate_direct_peer_address(address: &Multiaddr) -> Result<(), PeerlyError> {
    validate_and_extract_peer_id(address).map(|_| ())
}

/// Собирает и валидирует обновлённый `Config` из полей формы настроек.
pub fn build_updated_config(base: &Config, draft: &SettingsDraft) -> Result<Config, PeerlyError> {
    let trimmed_limit = draft.history_limit_raw.trim();
    // Пустое поле `(необязательно)` отключает авто-очистку (`0` записей).
    let history_limit = if trimmed_limit.is_empty() {
        0
    } else {
        trimmed_limit
            .parse::<usize>()
            .map_err(|_| ConfigError::InvalidHistoryLimit {
                raw: trimmed_limit.to_string(),
                max: MAX_CONFIGURABLE_HISTORY_LIMIT,
            })?
    };

    let mut next = base.clone();
    next.general.history_limit = history_limit;
    next.general.download_dir = draft
        .download_dir
        .clone()
        .filter(|path| !path.as_os_str().is_empty());
    next.general.app_directory_mode = draft.storage_mode;
    next.general.theme = draft.theme_name.clone();
    next.general.locale = draft.locale_name.clone();
    next.network.listen_addr = normalize_optional_field(&draft.listen_raw);
    next.network.signaling_url = normalize_optional_field(&draft.signaling_raw);
    next.network.allow_insecure_ws = draft.allow_insecure_ws;
    next.network.chunk_size = draft.chunk_size;
    next.validate()?;
    Ok(next)
}

fn normalize_optional_field(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

/// Разбирает пользовательский ввод контакта (`PeerId` или прямой `Multiaddr` с `/p2p/<PEER_ID>`).
pub fn parse_contact_entry(name_raw: &str, target_raw: &str) -> Result<ContactEntry, PeerlyError> {
    let name = name_raw.trim();
    if name.is_empty() {
        return Err(ConfigError::EmptyContactName.into());
    }

    let target = target_raw.trim();
    if target.is_empty() {
        return Err(ConfigError::EmptyAddress.into());
    }

    if target.starts_with('/') {
        let addr = target
            .parse::<Multiaddr>()
            .map_err(|source| ConfigError::InvalidAddress {
                address: target.to_string(),
                source,
            })?;
        let peer_id = validate_and_extract_peer_id(&addr)?;
        return Ok(ContactEntry {
            name: name.to_string(),
            peer_id: peer_id.to_string(),
            address: Some(addr.to_string()),
        });
    }

    let peer_id = target
        .parse::<PeerId>()
        .map_err(|err| ConfigError::InvalidContactPeerId {
            peer_id: target.to_string(),
            reason: err.to_string(),
        })?;
    Ok(ContactEntry {
        name: name.to_string(),
        peer_id: peer_id.to_string(),
        address: None,
    })
}

/// Клиентская ручка управления ядром: отправляет команды и читает снимки состояния.
#[derive(Clone)]
pub struct AppHandle {
    commands_tx: mpsc::Sender<AppCommand>,
    snapshots_rx: watch::Receiver<AppSnapshot>,
}

impl AppHandle {
    /// Создаёт пару каналов ядра и интерфейса с заданным начальным снимком.
    pub fn channel(
        initial_snapshot: AppSnapshot,
        capacity: usize,
    ) -> (Self, mpsc::Receiver<AppCommand>, watch::Sender<AppSnapshot>) {
        let (commands_tx, commands_rx) = mpsc::channel(capacity.max(1));
        let (snapshots_tx, snapshots_rx) = watch::channel(initial_snapshot);
        (
            Self {
                commands_tx,
                snapshots_rx,
            },
            commands_rx,
            snapshots_tx,
        )
    }

    /// Асинхронно отправляет команду в очередь ядра.
    pub async fn send(&self, command: AppCommand) -> Result<(), PeerlyError> {
        self.commands_tx
            .send(command)
            .await
            .map_err(|_| App::ChannelClosed.into())
    }

    /// Неблокирующе отправляет команду из синхронных обработчиков UI.
    pub fn try_send(&self, command: AppCommand) -> Result<(), PeerlyError> {
        self.commands_tx.try_send(command).map_err(|err| match err {
            mpsc::error::TrySendError::Full(_) => App::CommandQueueFull.into(),
            mpsc::error::TrySendError::Closed(_) => App::ChannelClosed.into(),
        })
    }

    /// Возвращает актуальную копию снимка состояния, сразу отпуская read-guard.
    pub fn snapshot(&self) -> AppSnapshot {
        self.snapshots_rx.borrow().clone()
    }

    /// Создаёт независимого подписчика на последующие обновления снимка.
    pub fn subscribe(&self) -> watch::Receiver<AppSnapshot> {
        self.snapshots_rx.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::identity;

    fn test_peer_id() -> PeerId {
        identity::Keypair::generate_ed25519().public().to_peer_id()
    }

    /// Проверяет детерминированную сортировку пиров и их адресов в снимке каталога.
    #[test]
    fn snapshot_collects_and_sorts_peers_deterministically()
    -> Result<(), Box<dyn std::error::Error>> {
        let local = test_peer_id();
        let peer_a = test_peer_id();
        let peer_b = test_peer_id();
        let mut catalog = PeerCatalog::new(local);

        let addr_2: Multiaddr = "/ip4/192.168.1.20/tcp/5002".parse()?;
        let addr_1: Multiaddr = "/ip4/192.168.1.10/tcp/5001".parse()?;
        catalog.discover(peer_a, addr_2.clone());
        catalog.discover(peer_a, addr_1.clone());
        catalog.discover(peer_b, addr_1.clone());

        let mut snapshot = AppSnapshot::new(local, PathBuf::from("downloads"));
        snapshot.sync_peers(&catalog);

        assert_eq!(snapshot.peers.len(), 2);
        assert!(snapshot.peers[0].peer_id.to_string() <= snapshot.peers[1].peer_id.to_string());

        let entry_a = snapshot
            .peers
            .iter()
            .find(|p| p.peer_id == peer_a)
            .ok_or("peer_a must be present")?;
        assert_eq!(entry_a.addresses, vec![addr_1, addr_2.clone()]);
        assert_eq!(entry_a.source, PeerSource::Mdns);
        assert!(!entry_a.is_connected);

        let mut connected = HashMap::new();
        connected.insert(peer_b, addr_2);
        snapshot.sync_peers_with_connected(&catalog, &connected);
        let entry_b = snapshot
            .peers
            .iter()
            .find(|p| p.peer_id == peer_b)
            .ok_or("peer_b must be present")?;
        assert!(entry_b.is_connected);

        let direct_peer = test_peer_id();
        let sig_peer = test_peer_id();
        let direct_addr: Multiaddr = "/ip4/10.0.0.5/tcp/5001".parse()?;
        let sig_addr: Multiaddr = "/ip4/198.51.100.2/udp/5002/quic-v1".parse()?;
        connected.insert(direct_peer, direct_addr);
        let mut sig_map = HashMap::new();
        sig_map.insert(sig_peer, vec![sig_addr]);
        let merged = AppSnapshot::collect_peers_with_sources(&catalog, &connected, &sig_map);
        assert_eq!(
            merged
                .iter()
                .find(|p| p.peer_id == direct_peer)
                .map(|p| p.source),
            Some(PeerSource::Direct)
        );
        assert_eq!(
            merged
                .iter()
                .find(|p| p.peer_id == sig_peer)
                .map(|p| p.source),
            Some(PeerSource::Signaling)
        );
        Ok(())
    }

    /// Проверяет отправку команд и получение снимков через `AppHandle`.
    #[tokio::test]
    async fn handle_sends_commands_and_receives_snapshot_updates()
    -> Result<(), Box<dyn std::error::Error>> {
        let local = test_peer_id();
        let initial = AppSnapshot::new(local, PathBuf::from("downloads"));
        let (handle, mut cmd_rx, snap_tx) = AppHandle::channel(initial, DEFAULT_COMMAND_CAPACITY);

        let mut updates = handle.subscribe();
        handle.try_send(AppCommand::DismissTransfer)?;
        handle.send(AppCommand::Shutdown).await?;

        assert_eq!(cmd_rx.recv().await, Some(AppCommand::DismissTransfer));
        assert_eq!(cmd_rx.recv().await, Some(AppCommand::Shutdown));

        let mut next = handle.snapshot();
        next.last_notice = Some("Peer is busy".into());
        snap_tx.send_replace(next.clone());

        updates.changed().await?;
        let observed = updates.borrow_and_update().clone();
        assert_eq!(observed.last_notice.as_deref(), Some("Peer is busy"));
        Ok(())
    }

    /// Проверяет отклонение relay-адресов и адресов без `/p2p/<PEER_ID>`.
    #[test]
    fn validates_direct_peer_addresses_and_rejects_relay() -> Result<(), Box<dyn std::error::Error>>
    {
        let peer = test_peer_id();
        let valid: Multiaddr = format!("/ip4/127.0.0.1/tcp/5001/p2p/{peer}").parse()?;
        let no_p2p: Multiaddr = "/ip4/127.0.0.1/tcp/5001".parse()?;
        let relay: Multiaddr =
            format!("/ip4/127.0.0.1/tcp/5001/p2p/{peer}/p2p-circuit/p2p/{peer}").parse()?;

        validate_direct_peer_address(&valid)?;
        assert!(matches!(
            validate_direct_peer_address(&no_p2p),
            Err(PeerlyError::App(App::InvalidPeerAddress { .. }))
        ));
        assert!(matches!(
            validate_direct_peer_address(&relay),
            Err(PeerlyError::App(App::InvalidPeerAddress { .. }))
        ));
        Ok(())
    }

    /// Проверяет переполнение ограниченной очереди команд (`CommandQueueFull`), `build_updated_config` и `parse_contact_entry`.
    #[test]
    fn handle_queue_config_builder_and_contact_parsing() -> Result<(), Box<dyn std::error::Error>> {
        let local = test_peer_id();
        let (handle, mut _cmd_rx, _snap_tx) =
            AppHandle::channel(AppSnapshot::new(local, PathBuf::from("dl")), 1);
        handle.try_send(AppCommand::DismissTransfer)?;
        assert!(matches!(
            handle.try_send(AppCommand::DismissTransfer),
            Err(PeerlyError::App(App::CommandQueueFull))
        ));

        let base = Config::default();
        let updated = build_updated_config(
            &base,
            &SettingsDraft {
                download_dir: Some(PathBuf::from("custom")),
                theme_name: None,
                locale_name: None,
                history_limit_raw: " ".into(),
                listen_raw: " /ip4/127.0.0.1/tcp/0 ".into(),
                signaling_raw: " ws://127.0.0.1:9000 ".into(),
                chunk_size: 256 * 1024,
                storage_mode: FSMode::Current,
                allow_insecure_ws: false,
            },
        )?;
        assert_eq!(updated.general.history_limit, 0);
        assert_eq!(
            updated.network.listen_addr.as_deref(),
            Some("/ip4/127.0.0.1/tcp/0")
        );
        assert_eq!(
            updated.network.signaling_url.as_deref(),
            Some("ws://127.0.0.1:9000")
        );

        assert!(
            build_updated_config(
                &base,
                &SettingsDraft {
                    download_dir: None,
                    theme_name: None,
                    locale_name: None,
                    history_limit_raw: "not-a-num".into(),
                    listen_raw: String::new(),
                    signaling_raw: String::new(),
                    chunk_size: 256 * 1024,
                    storage_mode: FSMode::System,
                    allow_insecure_ws: false,
                },
            )
            .is_err()
        );

        let remote = test_peer_id();
        let c1 = parse_contact_entry(" Alice ", &remote.to_string())?;
        assert_eq!(c1.name, "Alice");
        assert_eq!(c1.peer_id, remote.to_string());
        assert!(c1.address.is_none());

        let addr_str = format!("/ip4/127.0.0.1/tcp/7001/p2p/{remote}");
        let c2 = parse_contact_entry("Bob", &addr_str)?;
        assert_eq!(c2.peer_id, remote.to_string());
        assert_eq!(c2.address.as_deref(), Some(addr_str.as_str()));

        assert!(parse_contact_entry(" ", &remote.to_string()).is_err());
        assert!(parse_contact_entry("Bad", "/ip4/127.0.0.1/tcp/7001").is_err());
        Ok(())
    }
}
