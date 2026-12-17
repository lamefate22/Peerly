use super::*;
use crate::app::handle::{build_updated_config, parse_contact_entry};
use crate::core::toml::config::{CHUNK_SIZE_256_KIB, CHUNK_SIZE_512_KIB, Config};
use libp2p::identity;
use uuid::Uuid;

fn default_test_draft() -> SettingsDraft {
    SettingsDraft {
        download_dir: None,
        theme_name: None,
        locale_name: None,
        history_limit_raw: String::new(),
        listen_raw: String::new(),
        signaling_raw: String::new(),
        chunk_size: CHUNK_SIZE_256_KIB,
        storage_mode: FSMode::System,
        allow_insecure_ws: false,
    }
}

/// Проверяет вычисление прогресса для обычного и пустого файлов.
#[test]
fn computes_progress_percent_for_empty_and_nonempty_transfers() {
    let peer_id = identity::Keypair::generate_ed25519().public().to_peer_id();
    let mut transfer = TransferStatusView {
        bytes_transferred: 0,
        total_bytes: 0,
        chunks_done: 0,
        total_chunks: 0,
        duration_ms: 0,
        files_completed: 0,
        skipped_files: 0,
        resumed_files: 0,
        transfer_id: Uuid::new_v4(),
        peer_id,
        direction: TransferDirection::Incoming,
        stage: TransferStage::Preparing,
        file_name: "empty.txt".into(),
        current_file_name: "empty.txt".into(),
        file_hash_hex: None,
        destination_path: None,
        entries: vec![crate::app::handle::TransferFileView {
            file_size: 0,
            relative_path: "empty.txt".into(),
            file_hash_hex: String::new(),
        }]
        .into(),
    };
    assert_eq!(compute_progress_percent(&transfer), 0.0);

    transfer.stage = TransferStage::Completed;
    assert_eq!(compute_progress_percent(&transfer), 100.0);

    transfer.total_bytes = 200;
    transfer.bytes_transferred = 50;
    transfer.stage = TransferStage::Transferring;
    assert_eq!(compute_progress_percent(&transfer), 25.0);
}

/// Проверяет сборку и валидацию Config из формы настроек (включая пустые поля и неверный Multiaddr).
#[test]
fn builds_and_validates_config_from_settings_form() -> Result<(), Box<dyn std::error::Error>> {
    let base = Config::default();
    let valid_draft = SettingsDraft {
        download_dir: Some(PathBuf::from("custom-downloads")),
        theme_name: Some("Тёмная".into()),
        locale_name: Some("Русский".into()),
        history_limit_raw: " 25 ".into(),
        listen_raw: " /ip4/127.0.0.1/tcp/5001 ".into(),
        signaling_raw: "wss://signal.duckdns.org".into(),
        chunk_size: CHUNK_SIZE_512_KIB,
        storage_mode: FSMode::Current,
        allow_insecure_ws: false,
    };
    let valid = build_updated_config(&base, &valid_draft)?;
    assert_eq!(valid.general.history_limit, 25);
    assert_eq!(
        valid.general.download_dir,
        Some(PathBuf::from("custom-downloads"))
    );
    assert_eq!(valid.general.app_directory_mode, FSMode::Current);
    assert_eq!(valid.general.theme.as_deref(), Some("Тёмная"));
    assert_eq!(valid.general.locale.as_deref(), Some("Русский"));
    assert_eq!(
        valid.network.listen_addr.as_deref(),
        Some("/ip4/127.0.0.1/tcp/5001")
    );
    assert_eq!(valid.network.chunk_size, CHUNK_SIZE_512_KIB);
    assert_eq!(
        valid.network.signaling_url.as_deref(),
        Some("wss://signal.duckdns.org")
    );

    let empty_means_unlimited = build_updated_config(&base, &default_test_draft())?;
    assert_eq!(empty_means_unlimited.general.history_limit, 0);

    let unlimited = build_updated_config(
        &base,
        &SettingsDraft {
            history_limit_raw: "0".into(),
            ..default_test_draft()
        },
    )?;
    assert_eq!(unlimited.general.history_limit, 0);

    assert!(
        build_updated_config(
            &base,
            &SettingsDraft {
                history_limit_raw: "abc".into(),
                ..default_test_draft()
            },
        )
        .is_err()
    );
    assert!(
        build_updated_config(
            &base,
            &SettingsDraft {
                history_limit_raw: "20000".into(),
                ..default_test_draft()
            },
        )
        .is_err()
    );
    assert!(
        build_updated_config(
            &base,
            &SettingsDraft {
                history_limit_raw: "100".into(),
                listen_raw: "not-a-multiaddr".into(),
                ..default_test_draft()
            },
        )
        .is_err()
    );
    assert!(
        build_updated_config(
            &base,
            &SettingsDraft {
                history_limit_raw: "100".into(),
                signaling_raw: "ws://signal.duckdns.org:9000".into(),
                ..default_test_draft()
            },
        )
        .is_err()
    );
    Ok(())
}

/// Проверяет разбор контакта из PeerId и прямого Multiaddr.
#[test]
fn parses_contact_entries_from_peer_id_and_multiaddr() -> Result<(), Box<dyn std::error::Error>> {
    let peer_id = identity::Keypair::generate_ed25519().public().to_peer_id();
    let by_id = parse_contact_entry("Ноутбук", &peer_id.to_string())?;
    assert_eq!(by_id.name, "Ноутбук");
    assert_eq!(by_id.peer_id, peer_id.to_string());
    assert!(by_id.address.is_none());

    let addr_str = format!("/ip4/192.168.0.50/tcp/5001/p2p/{peer_id}");
    let by_addr = parse_contact_entry("Сервер", &addr_str)?;
    assert_eq!(by_addr.peer_id, peer_id.to_string());
    assert_eq!(by_addr.address.as_deref(), Some(addr_str.as_str()));

    assert!(parse_contact_entry("", &peer_id.to_string()).is_err());
    assert!(parse_contact_entry("Без p2p", "/ip4/127.0.0.1/tcp/5001").is_err());
    Ok(())
}

/// Проверяет извлечение хоста signaling и форматирование адреса пира.
#[test]
fn extracts_signaling_host_and_formats_peer_endpoint() -> Result<(), Box<dyn std::error::Error>> {
    assert_eq!(
        extract_signaling_host(Some("wss://signaling.duckdns.org/ws"), "signaling"),
        "signaling.duckdns.org"
    );
    assert_eq!(
        extract_signaling_host(Some("ws://127.0.0.1:9000"), "signaling"),
        "127.0.0.1:9000"
    );
    assert_eq!(extract_signaling_host(None, "signaling"), "signaling");

    let locale = UiLocale::russian_default();
    let peer = PeerInfo {
        peer_id: identity::Keypair::generate_ed25519().public().to_peer_id(),
        addresses: vec!["/ip4/192.168.0.112/tcp/5001".parse()?],
        source: PeerSource::Mdns,
        is_connected: false,
    };
    assert_eq!(format_peer_endpoint(&peer, &locale), "192.168.0.112 (mDNS)");
    Ok(())
}

/// Проверяет сборку полного адреса пира с суффиксом `/p2p/<PEER_ID>` и приоритетом не-loopback.
#[test]
fn builds_full_peer_address_preferring_non_loopback() -> Result<(), Box<dyn std::error::Error>> {
    let peer_id = identity::Keypair::generate_ed25519().public().to_peer_id();
    let peer = PeerInfo {
        peer_id,
        addresses: vec![
            "/ip4/127.0.0.1/tcp/5001".parse()?,
            "/ip4/192.168.0.42/tcp/5001".parse()?,
        ],
        source: PeerSource::Mdns,
        is_connected: false,
    };
    assert_eq!(
        format_full_peer_address(&peer).as_deref(),
        Some(format!("/ip4/192.168.0.42/tcp/5001/p2p/{peer_id}").as_str())
    );

    let already_full = PeerInfo {
        peer_id,
        addresses: vec![format!("/ip4/127.0.0.1/tcp/5001/p2p/{peer_id}").parse()?],
        source: PeerSource::Direct,
        is_connected: true,
    };
    assert_eq!(
        format_full_peer_address(&already_full).as_deref(),
        Some(format!("/ip4/127.0.0.1/tcp/5001/p2p/{peer_id}").as_str())
    );

    let empty = PeerInfo {
        peer_id,
        addresses: Vec::new(),
        source: PeerSource::Direct,
        is_connected: false,
    };
    assert!(format_full_peer_address(&empty).is_none());
    Ok(())
}

/// Проверяет форматирование размера входящего запроса для малых и крупных файлов на двух языках.
#[test]
fn formats_incoming_offer_size_with_kib_and_human_units() {
    let ru = UiLocale::russian_default();
    assert_eq!(format_offer_size(512, &ru), "512 Б");
    assert_eq!(format_offer_size(2048, &ru), "2.0 КиБ");
    assert_eq!(format_offer_size(1_048_576, &ru), "1024 КиБ (1.00 МиБ)");

    let en = UiLocale::english_default();
    assert_eq!(format_offer_size(1_048_576, &en), "1024 KiB (1.00 MiB)");
}

/// Проверяет построение иерархии папок и файлов и подсчёт итогов дерева.
#[test]
fn builds_offer_file_tree_with_nested_folders_and_totals() {
    let single = build_offer_file_tree(&[("TestFile.txt", 10_240)]);
    assert_eq!(single.total_files, 1);
    assert_eq!(single.total_folders, 0);
    assert_eq!(single.total_bytes, 10_240);
    assert_eq!(
        single.rows,
        vec![OfferTreeRow {
            size: 10_240,
            depth: 0,
            name: "TestFile.txt".into(),
            relative_path: "TestFile.txt".into(),
            is_dir: false,
        }]
    );

    let nested = build_offer_file_tree(&[
        ("SkyrimAE/Data/TestFile.txt", 1_000),
        ("SkyrimAE\\readme.txt", 240),
    ]);
    assert_eq!(nested.total_files, 2);
    assert_eq!(nested.total_folders, 2);
    assert_eq!(nested.total_bytes, 1_240);
    assert_eq!(nested.rows.len(), 4);
    assert_eq!(nested.rows[0].name, "SkyrimAE");
    assert!(nested.rows[0].is_dir);
    assert_eq!(nested.rows[0].depth, 0);
    assert_eq!(nested.rows[0].size, 1_240);
    assert_eq!(nested.rows[1].name, "Data");
    assert!(nested.rows[1].is_dir);
    assert_eq!(nested.rows[1].depth, 1);
    assert_eq!(nested.rows[1].size, 1_000);
    assert_eq!(nested.rows[2].name, "TestFile.txt");
    assert!(!nested.rows[2].is_dir);
    assert_eq!(nested.rows[2].depth, 2);
    assert_eq!(nested.rows[3].name, "readme.txt");
    assert!(!nested.rows[3].is_dir);
    assert_eq!(nested.rows[3].depth, 1);
}

/// Проверяет разбор ответов системного диалога выбора файлов (`extract_picked_paths`) и `upsert_asset_by_name`.
#[tokio::test]
async fn extracts_picked_paths_and_upserts_assets_without_duplicates()
-> Result<(), Box<dyn std::error::Error>> {
    assert_eq!(
        extract_picked_paths(Ok(Ok(Some(vec![PathBuf::from("a.txt")])))),
        Ok(Some(vec![PathBuf::from("a.txt")]))
    );
    assert_eq!(extract_picked_paths(Ok(Ok(None))), Ok(None));
    assert!(extract_picked_paths(Ok(Err(std::io::Error::other("dialog err").into()))).is_err());

    let (tx, rx) = futures::channel::oneshot::channel();
    drop(tx);
    assert_eq!(extract_picked_paths(rx.await), Ok(None));

    let mut items = vec![("Тёмная".to_string(), 1u32), ("Custom".to_string(), 2u32)];
    let replaced_idx = upsert_asset_by_name(&mut items, ("custom".into(), 99), |x| &x.0);
    assert_eq!(replaced_idx, 1);
    assert_eq!(items.len(), 2);
    assert_eq!(items[1].1, 99);

    let appended_idx = upsert_asset_by_name(&mut items, ("Nord".into(), 7), |x| &x.0);
    assert_eq!(appended_idx, 2);
    assert_eq!(items.len(), 3);
    Ok(())
}
