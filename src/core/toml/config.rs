//! Загрузка, сохранение и публикация настроек приложения.
//!
//! `Config` описывает данные, а `ConfigStore` владеет путём к TOML и текущим снимком.
//! Все изменения проходят через `update`/`reload`, поэтому подписчики получают
//! только проверенные настройки и сами применяют их к сети и UI.
//!
//! Путь к конфигу выбирается до чтения `Config`: `app_directory_mode` определяет
//! расположение рабочих данных, а родительский каталог конфигурации создаётся приложением.

use libp2p::{Multiaddr, PeerId, multiaddr::Protocol};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    io,
    path::{Path, PathBuf},
};
use thiserror::Error;
use tokio::{fs, io::AsyncWriteExt, sync::watch};

/// Лимит записей истории передач по умолчанию.
pub const DEFAULT_HISTORY_LIMIT: usize = 100;
/// Максимально допустимый настраиваемый лимит записей истории передач.
pub const MAX_CONFIGURABLE_HISTORY_LIMIT: usize = 10_000;
/// Уменьшенный размер чанка (128 KiB).
pub const CHUNK_SIZE_128_KIB: u64 = 128 * 1024;
/// Размер чанка по умолчанию (256 KiB).
pub const CHUNK_SIZE_256_KIB: u64 = crate::storage::chunker::DEFAULT_CHUNK_SIZE;
/// Увеличенный размер чанка (512 KiB).
pub const CHUNK_SIZE_512_KIB: u64 = 512 * 1024;
/// Максимально допустимый размер чанка (1024 KiB = 1 MiB).
pub const MAX_CONFIGURABLE_CHUNK_SIZE: u64 = crate::storage::chunker::MAX_CHUNK_SIZE;
/// Поддерживаемые варианты размера чанка для выпадающего списка в настройках.
pub const CHUNK_SIZE_PRESETS: &[u64] = &[
    CHUNK_SIZE_128_KIB,
    CHUNK_SIZE_256_KIB,
    CHUNK_SIZE_512_KIB,
    MAX_CONFIGURABLE_CHUNK_SIZE,
];

const fn default_chunk_size() -> u64 {
    CHUNK_SIZE_256_KIB
}

/// Возвращает `true`, если `Multiaddr` содержит relay-сегмент (`p2p-circuit`).
pub fn has_relay_component(address: &Multiaddr) -> bool {
    address
        .iter()
        .any(|part| matches!(part, Protocol::P2pCircuit))
}

/// Возвращает `PeerId`, если `Multiaddr` оканчивается сегментом `/p2p/<PEER_ID>`.
pub fn ends_with_peer_id(address: &Multiaddr) -> Option<PeerId> {
    match address.iter().last() {
        Some(Protocol::P2p(id)) => Some(id),
        _ => None,
    }
}

/// Корневая структура настроек приложения (`config.toml`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Общие параметры поведения, каталогов и внешнего вида приложения.
    pub general: General,
    /// Параметры сетевого узла `libp2p` и сервера signaling.
    pub network: Network,
    /// Сохранённая адресная книга контактов пользователя.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contacts: Vec<ContactEntry>,
}

/// Запись сохранённого контакта в адресной книге пользователя.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ContactEntry {
    /// Отображаемое имя контакта.
    pub name: String,
    /// Строковый идентификатор `PeerId` контакта.
    pub peer_id: String,
    /// Необязательный полный прямой `Multiaddr` вида `.../p2p/<PEER_ID>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
}

/// Общие настройки приложения, интерфейса и локального хранилища.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct General {
    /// Каталог сохранения входящих файлов по умолчанию.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_dir: Option<PathBuf>,
    /// Имя или путь к TOML-файлу темы интерфейса.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub theme: Option<String>,
    /// Имя или путь к TOML-файлу языка интерфейса.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub locale: Option<String>,
    /// Максимальное число записей в истории передач (`0` отключает авто-очистку).
    pub history_limit: usize,
    /// Где хранить рабочие данные. Изменение применяется приложением при запуске.
    pub app_directory_mode: FSMode,
}

impl Default for General {
    fn default() -> Self {
        Self {
            history_limit: DEFAULT_HISTORY_LIMIT,
            app_directory_mode: FSMode::default(),
            download_dir: None,
            theme: None,
            locale: None,
        }
    }
}

/// Сетевые настройки узла, размера чанков и подключения к signaling.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Network {
    /// None означает, что автоматическое подключение не требуется.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connect_to: Option<String>,
    /// Локальный адрес прослушивания узла (Multiaddr).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listen_addr: Option<String>,
    /// URL сервера-регистратора signaling (`wss://...` или локальный `ws://...`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signaling_url: Option<String>,
    /// Максимальный размер чанка при передаче файлов (в байтах).
    #[serde(default = "default_chunk_size")]
    pub chunk_size: u64,
    /// Разрешить незашифрованный `ws://` для внешних адресов (только для отладки).
    #[serde(default)]
    pub allow_insecure_ws: bool,
}

impl Default for Network {
    fn default() -> Self {
        Self {
            connect_to: None,
            listen_addr: None,
            signaling_url: None,
            chunk_size: CHUNK_SIZE_256_KIB,
            allow_insecure_ws: false,
        }
    }
}

/// Режим выбора каталога для ключей, логов и пользовательских ассетов.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FSMode {
    /// Стандартный пользовательский каталог ОС (`config_dir` / `AppData`).
    #[default]
    System,
    /// Рабочий каталог запуска приложения.
    Current,
}

/// Ошибки чтения, валидации и атомарной записи TOML-конфигурации.
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("Failed to read config {}: {source}", .path.display())]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("Invalid TOML config {}: {source}", .path.display())]
    Parse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("Failed to serialize config: {0}")]
    Serialize(#[from] toml::ser::Error),
    #[error("Failed to save config {}: {source}", .path.display())]
    Write {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("Config path must contain a file name: {}", .0.display())]
    InvalidPath(PathBuf),
    #[error("Invalid network address {address:?}: {source}")]
    InvalidAddress {
        address: String,
        #[source]
        source: libp2p::multiaddr::Error,
    },
    #[error("Network address cannot be empty.")]
    EmptyAddress,
    #[error("Relay addresses (p2p-circuit) are not supported: {address:?}")]
    RelayAddressNotSupported { address: String },
    #[error("Contact name cannot be empty.")]
    EmptyContactName,
    #[error("Invalid contact PeerId {peer_id:?}: {reason}")]
    InvalidContactPeerId { peer_id: String, reason: String },
    #[error("Duplicate contact for PeerId {peer_id}")]
    DuplicateContactPeerId { peer_id: String },
    #[error("Contact address {address:?} must end with /p2p/{peer_id}")]
    ContactAddressMismatch { address: String, peer_id: String },
    #[error("History limit must be an integer between 0 and {max}: {raw:?}")]
    InvalidHistoryLimit { raw: String, max: usize },
    #[error("Chunk size {chunk_size} must be between 1 and {max} bytes")]
    InvalidChunkSize { chunk_size: u64, max: u64 },
    #[error(transparent)]
    Signaling(#[from] signaling_proto::SignalingProtoError),
}

/// Разбирает прямой `Multiaddr`, отсеивая пустые строки и адреса relay (`p2p-circuit`).
fn validate_direct_multiaddr(raw: &str) -> Result<Multiaddr, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ConfigError::EmptyAddress);
    }
    let parsed = trimmed
        .parse::<Multiaddr>()
        .map_err(|source| ConfigError::InvalidAddress {
            address: raw.to_string(),
            source,
        })?;
    if has_relay_component(&parsed) {
        return Err(ConfigError::RelayAddressNotSupported {
            address: raw.to_string(),
        });
    }
    Ok(parsed)
}

impl Config {
    /// Разбор TOML и проверка значений выполняются до возврата конфигурации.
    pub async fn load(path: &Path) -> Result<Self, ConfigError> {
        let contents = fs::read_to_string(path)
            .await
            .map_err(|source| ConfigError::Read {
                path: path.to_path_buf(),
                source,
            })?;

        let config: Self = toml::from_str(&contents).map_err(|source| ConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
        config.validate()?;
        Ok(config)
    }

    /// Проверяет корректность лимитов, чанков, адресов сети и списка контактов.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.general.history_limit > MAX_CONFIGURABLE_HISTORY_LIMIT {
            return Err(ConfigError::InvalidHistoryLimit {
                raw: self.general.history_limit.to_string(),
                max: MAX_CONFIGURABLE_HISTORY_LIMIT,
            });
        }
        if self.network.chunk_size == 0 || self.network.chunk_size > MAX_CONFIGURABLE_CHUNK_SIZE {
            return Err(ConfigError::InvalidChunkSize {
                chunk_size: self.network.chunk_size,
                max: MAX_CONFIGURABLE_CHUNK_SIZE,
            });
        }
        for address in [&self.network.connect_to, &self.network.listen_addr]
            .into_iter()
            .flatten()
        {
            validate_direct_multiaddr(address)?;
        }
        if let Some(signaling_url) = &self.network.signaling_url {
            if signaling_url.trim().is_empty() {
                return Err(ConfigError::EmptyAddress);
            }
            signaling_proto::validate_signaling_url(signaling_url, self.network.allow_insecure_ws)?;
        }

        let mut seen_peers = HashSet::with_capacity(self.contacts.len());
        for contact in &self.contacts {
            if contact.name.trim().is_empty() {
                return Err(ConfigError::EmptyContactName);
            }
            let parsed_peer = contact.peer_id.trim().parse::<PeerId>().map_err(|err| {
                ConfigError::InvalidContactPeerId {
                    peer_id: contact.peer_id.clone(),
                    reason: err.to_string(),
                }
            })?;
            if !seen_peers.insert(parsed_peer) {
                return Err(ConfigError::DuplicateContactPeerId {
                    peer_id: parsed_peer.to_string(),
                });
            }
            if let Some(raw_addr) = &contact.address {
                let parsed_addr = validate_direct_multiaddr(raw_addr)?;
                if ends_with_peer_id(&parsed_addr) != Some(parsed_peer) {
                    return Err(ConfigError::ContactAddressMismatch {
                        address: raw_addr.clone(),
                        peer_id: parsed_peer.to_string(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Сохраняет весь снимок через временный файл рядом с целевым.
    /// Ошибка записи временного файла не обрезает существующий TOML.
    pub async fn save(&self, path: &Path) -> Result<(), ConfigError> {
        self.validate()?;
        save_toml_atomic(path, self).await
    }
}

/// Атомарно сериализует и записывает TOML-структуру на диск через временный файл.
pub(crate) async fn save_toml_atomic<T: Serialize>(
    path: &Path,
    value: &T,
) -> Result<(), ConfigError> {
    if path.file_name().is_none() {
        return Err(ConfigError::InvalidPath(path.to_path_buf()));
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .await
            .map_err(|source| ConfigError::Write {
                path: path.to_path_buf(),
                source,
            })?;
    }

    let contents = toml::to_string_pretty(value)?;
    let temp_path = path.with_file_name(format!(".peerly-tmp-{}.tmp", uuid::Uuid::new_v4()));

    // create_new не позволяет случайно открыть чужой существующий файл.
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp_path)
        .await
        .map_err(|source| ConfigError::Write {
            path: path.to_path_buf(),
            source,
        })?;

    let result = async {
        file.write_all(contents.as_bytes()).await?;
        file.sync_all().await?;
        drop(file); // Закрываем handle до переименования, в том числе на Windows.
        fs::rename(&temp_path, path).await
    }
    .await;

    if result.is_err() {
        // Ошибка очистки не должна скрывать исходную ошибку сохранения.
        let _ = fs::remove_file(&temp_path).await;
    }

    result.map_err(|source| ConfigError::Write {
        path: path.to_path_buf(),
        source,
    })
}

/// Единственный владелец изменений. &mut self не позволяет вызвать два update
/// одновременно через один store. GUI отправляет владельцу новые настройки.
///
/// watch хранит последний снимок, а не очередь всех промежуточных изменений.
/// Сохранение настроек не означает автоматическое переподключение Swarm.
pub struct ConfigStore {
    path: PathBuf,
    updates: watch::Sender<Config>,
}

impl ConfigStore {
    /// Загружает существующий файл или создаёт настройки по умолчанию.
    /// Повреждённый или недоступный файл не заменяется настройками по умолчанию.
    pub async fn open(path: PathBuf) -> Result<Self, ConfigError> {
        let config = match Config::load(&path).await {
            Ok(config) => config,
            Err(ConfigError::Read { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
                let config = Config::default();
                config.save(&path).await?;
                config
            }
            Err(error) => return Err(error),
        };

        // Начальный receiver не нужен: компоненты подписываются через subscribe.
        let (updates, _) = watch::channel(config);
        Ok(Self { path, updates })
    }

    /// Возвращает самостоятельную копию для редактирования, например в GUI.
    pub fn current(&self) -> Config {
        self.updates.borrow().clone()
    }

    /// При подписке уже доступен текущий снимок через borrow().
    /// changed() ожидает последующее изменение.
    #[cfg(test)]
    pub fn subscribe(&self) -> watch::Receiver<Config> {
        self.updates.subscribe()
    }

    /// GUI: проверить -> сохранить -> опубликовать.
    /// Если проверка или сохранение вернули ошибку, снимок остаётся прежним.
    pub async fn update(&mut self, next: Config) -> Result<(), ConfigError> {
        next.save(&self.path).await?;
        self.publish(next);
        Ok(())
    }

    /// Изменение файла: перечитать -> проверить -> опубликовать.
    /// Файл не перезаписывается; автоматическое наблюдение добавляется отдельно.
    #[cfg(test)]
    pub async fn reload(&mut self) -> Result<(), ConfigError> {
        let next = Config::load(&self.path).await?;
        self.publish(next);
        Ok(())
    }

    fn publish(&mut self, next: Config) {
        // Отпускаем read guard ДО send_replace, которому нужна запись.
        let changed = *self.updates.borrow() != next;
        if changed {
            // В отличие от send, работает и при отсутствии подписчиков.
            self.updates.send_replace(next);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestDir;

    /// Проверяет создание конфигурации по умолчанию при отсутствии TOML-файла.
    #[tokio::test]
    async fn open_creates_default_config_when_missing() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let config_path = dir.path.join("config.toml");

        let store = ConfigStore::open(config_path.clone()).await?;
        assert!(tokio::fs::try_exists(&config_path).await?);
        assert_eq!(store.current(), Config::default());
        Ok(())
    }

    /// Проверяет отказ при невалидном TOML и неизвестных полях (deny_unknown_fields).
    #[tokio::test]
    async fn rejects_invalid_toml_and_unknown_fields() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let broken_path = dir.path.join("broken.toml");
        fs::write(&broken_path, "not = [valid toml").await?;

        assert!(matches!(
            ConfigStore::open(broken_path).await,
            Err(ConfigError::Parse { .. })
        ));

        let unknown_path = dir.path.join("unknown.toml");
        fs::write(&unknown_path, "[general]\nunknown_key = true\n").await?;

        assert!(matches!(
            Config::load(&unknown_path).await,
            Err(ConfigError::Parse { .. })
        ));
        Ok(())
    }

    /// Проверяет отказ при невалидном Multiaddr без порчи уже сохранённого файла.
    #[tokio::test]
    async fn update_rejects_invalid_address_without_corrupting_file()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let config_path = dir.path.join("config.toml");
        let mut store = ConfigStore::open(config_path.clone()).await?;

        let mut valid = store.current();
        valid.network.listen_addr = Some("/ip4/127.0.0.1/tcp/5001".into());
        store.update(valid.clone()).await?;
        let saved_before = fs::read_to_string(&config_path).await?;

        let mut invalid = valid.clone();
        invalid.network.connect_to = Some("invalid multiaddr".into());
        assert!(matches!(
            store.update(invalid).await,
            Err(ConfigError::InvalidAddress { .. })
        ));

        assert_eq!(store.current(), valid);
        assert_eq!(fs::read_to_string(&config_path).await?, saved_before);

        let mut relay = valid.clone();
        relay.network.connect_to = Some("/ip4/127.0.0.1/tcp/5001/p2p-circuit".into());
        assert!(matches!(
            store.update(relay).await,
            Err(ConfigError::RelayAddressNotSupported { .. })
        ));

        let mut empty = valid.clone();
        empty.network.listen_addr = Some("   ".into());
        assert!(matches!(
            store.update(empty).await,
            Err(ConfigError::EmptyAddress)
        ));

        let mut bad_ws = valid;
        bad_ws.network.signaling_url = Some("ws://signal.duckdns.org:9000".into());
        bad_ws.network.allow_insecure_ws = false;
        assert!(matches!(
            store.update(bad_ws).await,
            Err(ConfigError::Signaling(_))
        ));
        Ok(())
    }

    /// Проверяет публикацию обновлений через watch при update и reload.
    #[tokio::test]
    async fn update_and_reload_notify_subscribers() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let config_path = dir.path.join("config.toml");
        let mut store = ConfigStore::open(config_path.clone()).await?;
        let mut updates = store.subscribe();

        let mut next = store.current();
        next.general.app_directory_mode = FSMode::Current;
        store.update(next.clone()).await?;

        updates.changed().await?;
        assert_eq!(*updates.borrow_and_update(), next);

        fs::write(
            &config_path,
            "[general]\napp_directory_mode = \"system\"\n\n[network]\nconnect_to = \"/ip4/127.0.0.1/tcp/7000\"\n",
        )
        .await?;
        store.reload().await?;

        updates.changed().await?;
        let reloaded = updates.borrow_and_update().clone();
        assert_eq!(reloaded.general.app_directory_mode, FSMode::System);
        assert_eq!(
            reloaded.network.connect_to.as_deref(),
            Some("/ip4/127.0.0.1/tcp/7000")
        );
        assert_eq!(reloaded.network.chunk_size, CHUNK_SIZE_256_KIB);

        next.network.chunk_size = CHUNK_SIZE_512_KIB;
        store.update(next.clone()).await?;
        assert_eq!(store.current().network.chunk_size, CHUNK_SIZE_512_KIB);

        let mut invalid_chunk = next;
        invalid_chunk.network.chunk_size = 0;
        assert!(matches!(
            store.update(invalid_chunk).await,
            Err(ConfigError::InvalidChunkSize { .. })
        ));
        Ok(())
    }

    /// Проверяет сохранение, загрузку и валидацию контактов в конфиге.
    #[tokio::test]
    async fn validates_and_persists_contacts() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let config_path = dir.path.join("config.toml");
        let mut store = ConfigStore::open(config_path).await?;

        let peer_id = libp2p::identity::Keypair::generate_ed25519()
            .public()
            .to_peer_id();
        let other_peer = libp2p::identity::Keypair::generate_ed25519()
            .public()
            .to_peer_id();

        let mut cfg = store.current();
        cfg.contacts.push(ContactEntry {
            name: "Домашний ПК".into(),
            peer_id: peer_id.to_string(),
            address: Some(format!("/ip4/127.0.0.1/tcp/5001/p2p/{peer_id}")),
        });
        store.update(cfg.clone()).await?;
        assert_eq!(store.current().contacts.len(), 1);

        let mut dup = cfg.clone();
        dup.contacts.push(ContactEntry {
            name: "Дубль".into(),
            peer_id: peer_id.to_string(),
            address: None,
        });
        assert!(matches!(
            store.update(dup).await,
            Err(ConfigError::DuplicateContactPeerId { .. })
        ));

        let mut mismatch = cfg;
        mismatch.contacts[0].address = Some(format!("/ip4/127.0.0.1/tcp/5001/p2p/{other_peer}"));
        assert!(matches!(
            store.update(mismatch).await,
            Err(ConfigError::ContactAddressMismatch { .. })
        ));

        // Контакт с relay-адресом, пустым именем или лимитом истории сверх максимума отклоняется.
        let mut relay_contact = Config::default();
        relay_contact.contacts.push(ContactEntry {
            name: "Relay".into(),
            peer_id: peer_id.to_string(),
            address: Some(format!(
                "/ip4/127.0.0.1/tcp/5001/p2p/{peer_id}/p2p-circuit/p2p/{peer_id}"
            )),
        });
        assert!(matches!(
            relay_contact.validate(),
            Err(ConfigError::RelayAddressNotSupported { .. })
        ));

        let mut huge_limit = Config::default();
        huge_limit.general.history_limit = MAX_CONFIGURABLE_HISTORY_LIMIT + 1;
        assert!(matches!(
            huge_limit.validate(),
            Err(ConfigError::InvalidHistoryLimit { .. })
        ));

        let mut huge_chunk = Config::default();
        huge_chunk.network.chunk_size = MAX_CONFIGURABLE_CHUNK_SIZE + 1;
        assert!(matches!(
            huge_chunk.validate(),
            Err(ConfigError::InvalidChunkSize { .. })
        ));
        Ok(())
    }
}
