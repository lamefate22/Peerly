//! Разбор аргументов командной строки Peerly.

use crate::core::toml::config::{ends_with_peer_id, has_relay_component};
use clap::Parser;
use libp2p::Multiaddr;
use std::path::PathBuf;

/// Аргументы запуска приложения из командной строки.
#[derive(Debug, Parser)]
#[command(name = "peerly", version, about = "Direct peer-to-peer file transfer")]
pub struct Args {
    /// Путь к TOML-файлу конфигурации. Имеет приоритет над PEERLY_CONFIG и каталогом данных.
    #[arg(long, value_name = "PATH")]
    pub config: Option<PathBuf>,

    /// Каталог этого узла: identity.key и logs. По умолчанию — из config.toml (системный).
    #[arg(long, value_name = "PATH")]
    pub data_dir: Option<PathBuf>,

    /// Адрес прослушивания. Перекрывает listen_addr из config.toml только на текущий запуск.
    #[arg(long, value_name = "MULTIADDR", value_parser = parse_listen_address)]
    pub listen: Option<Multiaddr>,

    /// Полный прямой адрес другого узла, заканчивающийся на /p2p/<PEER_ID>.
    #[arg(long, value_name = "MULTIADDR", value_parser = parse_peer_address)]
    pub connect: Option<Multiaddr>,

    /// Запуск без графического окна (для автоматического или консольного тестирования).
    #[arg(long, default_value_t = false)]
    pub headless: bool,
}

/// Разбирает и проверяет адрес прослушивания без relay (`p2p-circuit`).
pub fn parse_listen_address(value: &str) -> Result<Multiaddr, String> {
    let address = value
        .parse::<Multiaddr>()
        .map_err(|error| error.to_string())?;

    if has_relay_component(&address) {
        return Err("relay listen addresses (p2p-circuit) are not supported".into());
    }

    Ok(address)
}

/// Разбирает и проверяет прямой адрес целевого пира без relay (`p2p-circuit`), оканчивающийся на `/p2p/<PEER_ID>`.
pub fn parse_peer_address(value: &str) -> Result<Multiaddr, String> {
    let address = parse_listen_address(value)?;
    if ends_with_peer_id(&address).is_none() {
        return Err("peer address must end with /p2p/<PEER_ID>".into());
    }

    Ok(address)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Проверяет разбор всех флагов локального узла и значений по умолчанию.
    #[test]
    fn parses_local_peer_flags() -> Result<(), Box<dyn std::error::Error>> {
        let peer = libp2p::identity::Keypair::generate_ed25519()
            .public()
            .to_peer_id();
        let target = format!("/ip4/127.0.0.1/tcp/5001/p2p/{peer}");
        let args = Args::try_parse_from([
            "peerly",
            "--config",
            "custom/peerly.toml",
            "--data-dir",
            "local peers/peer-b",
            "--listen",
            "/ip4/127.0.0.1/tcp/0",
            "--connect",
            target.as_str(),
        ])?;

        assert_eq!(args.config, Some(PathBuf::from("custom/peerly.toml")));
        assert_eq!(args.data_dir, Some(PathBuf::from("local peers/peer-b")));
        assert_eq!(
            args.listen.as_ref().map(ToString::to_string).as_deref(),
            Some("/ip4/127.0.0.1/tcp/0")
        );
        assert_eq!(args.connect.ok_or("missing --connect")?.to_string(), target);
        assert!(!args.headless);

        let default_args = Args::try_parse_from(["peerly"])?;
        assert!(default_args.config.is_none());
        assert!(default_args.listen.is_none());

        let headless_args = Args::try_parse_from(["peerly", "--headless"])?;
        assert!(headless_args.headless);
        Ok(())
    }

    /// Проверяет отклонение невалидных, неполных и relay-адресов в `--connect` / `--listen`.
    #[test]
    fn rejects_invalid_unidentified_and_relay_targets() {
        let peer = libp2p::identity::Keypair::generate_ed25519()
            .public()
            .to_peer_id();
        let relay = format!("/ip4/127.0.0.1/tcp/5001/p2p/{peer}/p2p-circuit/p2p/{peer}");

        for target in ["not an address", "/ip4/127.0.0.1/tcp/5001", relay.as_str()] {
            assert!(Args::try_parse_from(["peerly", "--connect", target]).is_err());
        }
        assert!(Args::try_parse_from(["peerly", "--listen", "not an address"]).is_err());
    }
}
