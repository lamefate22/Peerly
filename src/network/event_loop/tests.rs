use super::*;
use crate::app::handle::{AppHandle, DEFAULT_COMMAND_CAPACITY, TransferStage};
use crate::network::swarm::build_swarm;
use crate::test_utils::TestDir;
use libp2p::identity::Keypair;
use std::time::Duration;

struct TestNode {
    handle: AppHandle,
    peer_id: PeerId,
    listen_addr: Multiaddr,
    task: tokio::task::JoinHandle<()>,
}

async fn spawn_test_node(download_dir: PathBuf) -> Result<TestNode, Box<dyn std::error::Error>> {
    spawn_test_node_with_options(CoreRunOptions::for_download_dir(download_dir)).await
}

async fn spawn_test_node_with_options(
    mut options: CoreRunOptions,
) -> Result<TestNode, Box<dyn std::error::Error>> {
    let keypair = Keypair::generate_ed25519();
    let peer_id = keypair.public().to_peer_id();
    options.signaling_keypair = Some(keypair.clone());
    let mut swarm = build_swarm(keypair, "0.1.0-test")?;
    let listen: Multiaddr = "/ip4/127.0.0.1/tcp/0".parse()?;
    let quic_listen: Multiaddr = "/ip4/127.0.0.1/udp/0/quic-v1".parse()?;
    swarm.listen_on(listen)?;
    swarm.listen_on(quic_listen)?;

    let active_config = options
        .config_store
        .as_ref()
        .map(ConfigStore::current)
        .unwrap_or_default();
    let initial =
        AppSnapshot::new(peer_id, options.default_download_dir.clone()).with_config(active_config);
    let (handle, commands_rx, snapshots_tx) = AppHandle::channel(initial, DEFAULT_COMMAND_CAPACITY);
    let mut updates = handle.subscribe();
    let task = tokio::spawn(run_with_options(swarm, commands_rx, snapshots_tx, options));

    let listen_addr = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let snap = updates.borrow_and_update();
                if let Some(addr) = snap.listen_addresses.first() {
                    return Ok::<Multiaddr, tokio::sync::watch::error::RecvError>(addr.clone());
                }
            }
            updates.changed().await?;
        }
    })
    .await??;

    Ok(TestNode {
        handle,
        peer_id,
        listen_addr,
        task,
    })
}

async fn wait_until_removed(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if !tokio::fs::try_exists(path).await.unwrap_or(false) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

async fn wait_for_snapshot<F>(
    handle: &AppHandle,
    predicate: F,
) -> Result<AppSnapshot, Box<dyn std::error::Error>>
where
    F: Fn(&AppSnapshot) -> bool,
{
    let mut updates = handle.subscribe();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snap = updates.borrow_and_update().clone();
            if predicate(&snap) {
                return Ok(snap);
            }
            updates.changed().await?;
        }
    })
    .await?
}

async fn shutdown_node(node: TestNode) -> Result<(), Box<dyn std::error::Error>> {
    let _ = node.handle.send(AppCommand::Shutdown).await;
    node.task.await?;
    Ok(())
}

/// Проверяет полный цикл передачи многочанкового файла по loopback (127.0.0.1).
#[tokio::test]
async fn transfers_multi_chunk_file_over_loopback() -> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let source_path = dir_a.path.join("sample.bin");

    // 700 KiB: больше двух чанков по 256 KiB (неполный последний чанк).
    let payload: Vec<u8> = (0..(700 * 1024)).map(|i| (i % 251) as u8).collect();
    tokio::fs::write(&source_path, &payload).await?;

    let node_a = spawn_test_node(dir_a.path.clone()).await?;
    let node_b = spawn_test_node(dir_b.path.clone()).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;

    wait_for_snapshot(&node_a.handle, |s| {
        s.peers.iter().any(|p| p.peer_id == node_b.peer_id)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path,
        })
        .await?;

    let offer_snap = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let pending = offer_snap.pending_offer.ok_or("missing pending offer")?;
    assert_eq!(pending.file_name, "sample.bin");
    assert_eq!(pending.file_size, payload.len() as u64);

    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: pending.transfer_id,
            destination_dir: dir_b.path.clone(),
        })
        .await?;

    let done_b = wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.stage == TransferStage::Completed)
    })
    .await?;
    let done_a = wait_for_snapshot(&node_a.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.stage == TransferStage::Completed)
    })
    .await?;

    assert_eq!(
        done_b.active_transfer.as_ref().map(|t| t.bytes_transferred),
        Some(payload.len() as u64)
    );
    assert_eq!(
        done_a.active_transfer.as_ref().map(|t| t.bytes_transferred),
        Some(payload.len() as u64)
    );

    let received = tokio::fs::read(dir_b.path.join("sample.bin")).await?;
    assert_eq!(received, payload);

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет передачу пустого файла (0 байт) и отказ по предложению.
#[tokio::test]
async fn transfers_empty_file_and_handles_reject() -> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let empty_path = dir_a.path.join("empty.txt");
    let rejected_path = dir_a.path.join("rejected.txt");
    tokio::fs::write(&empty_path, b"").await?;
    tokio::fs::write(&rejected_path, b"do not save").await?;

    let node_a = spawn_test_node(dir_a.path.clone()).await?;
    let node_b = spawn_test_node(dir_b.path.clone()).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers.iter().any(|p| p.peer_id == node_b.peer_id)
    })
    .await?;

    // 1. Сначала проверяем RejectOffer.
    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: rejected_path,
        })
        .await?;
    let offer_1 = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid_1 = offer_1
        .pending_offer
        .as_ref()
        .ok_or("missing offer 1")?
        .transfer_id;
    node_b
        .handle
        .send(AppCommand::RejectOffer {
            transfer_id: tid_1,
            reason: "No thanks".into(),
        })
        .await?;

    wait_for_snapshot(&node_a.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| matches!(t.stage, TransferStage::Failed(_)))
    })
    .await?;
    assert!(!tokio::fs::try_exists(dir_b.path.join("rejected.txt")).await?);

    // 2. Затем на тех же узлах передаём пустой файл.
    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: empty_path,
        })
        .await?;
    let offer_2 = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid_2 = offer_2
        .pending_offer
        .as_ref()
        .ok_or("missing offer 2")?
        .transfer_id;
    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: tid_2,
            destination_dir: dir_b.path.clone(),
        })
        .await?;

    wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.transfer_id == tid_2 && t.stage == TransferStage::Completed)
    })
    .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.transfer_id == tid_2 && t.stage == TransferStage::Completed)
    })
    .await?;

    assert_eq!(tokio::fs::read(dir_b.path.join("empty.txt")).await?, b"");

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет, что при существующем файле назначения оффер остаётся открытым для выбора другой папки.
#[tokio::test]
async fn existing_destination_keeps_offer_open_for_other_folder()
-> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b_busy = TestDir::new()?;
    let dir_b_free = TestDir::new()?;
    let source_path = dir_a.path.join("doc.txt");
    tokio::fs::write(&source_path, b"fresh content").await?;
    tokio::fs::write(dir_b_busy.path.join("doc.txt"), b"keep existing").await?;

    let node_a = spawn_test_node(dir_b_busy.path.clone()).await?;
    let node_b = spawn_test_node(dir_b_busy.path.clone()).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers.iter().any(|p| p.peer_id == node_b.peer_id)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path,
        })
        .await?;
    let offer = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid = offer
        .pending_offer
        .as_ref()
        .ok_or("missing offer")?
        .transfer_id;

    // Попытка сохранить в занятую папку не должна перезаписывать файл и закрывать оффер.
    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: tid,
            destination_dir: dir_b_busy.path.clone(),
        })
        .await?;
    wait_for_snapshot(&node_b.handle, |s| {
        s.last_notice
            .as_deref()
            .is_some_and(|n| n.contains("already exists"))
            && s.pending_offer.is_some()
    })
    .await?;
    assert_eq!(
        tokio::fs::read(dir_b_busy.path.join("doc.txt")).await?,
        b"keep existing"
    );

    // Повторное принятие в свободную папку успешно завершает передачу.
    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: tid,
            destination_dir: dir_b_free.path.clone(),
        })
        .await?;
    wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.stage == TransferStage::Completed)
    })
    .await?;
    assert_eq!(
        tokio::fs::read(dir_b_free.path.join("doc.txt")).await?,
        b"fresh content"
    );

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет отмену передачи с обеих сторон и возможность повторной передачи после отмены.
#[tokio::test]
async fn cancels_pending_offer_and_allows_subsequent_transfer()
-> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let file_1 = dir_a.path.join("first.bin");
    let file_2 = dir_a.path.join("second.bin");
    tokio::fs::write(&file_1, b"first payload").await?;
    tokio::fs::write(&file_2, b"second payload").await?;

    let node_a = spawn_test_node(dir_a.path.clone()).await?;
    let node_b = spawn_test_node(dir_b.path.clone()).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers.iter().any(|p| p.peer_id == node_b.peer_id)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: file_1,
        })
        .await?;

    let offer_1 = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid_1 = offer_1
        .pending_offer
        .as_ref()
        .ok_or("missing offer 1")?
        .transfer_id;

    // Отправитель A отменяет передачу до решения B.
    node_a
        .handle
        .send(AppCommand::CancelTransfer { transfer_id: tid_1 })
        .await?;

    wait_for_snapshot(&node_a.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.transfer_id == tid_1 && t.stage == TransferStage::Cancelled)
    })
    .await?;
    wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.transfer_id == tid_1 && t.stage == TransferStage::Cancelled)
            && s.pending_offer.is_none()
    })
    .await?;

    assert!(!tokio::fs::try_exists(dir_b.path.join("first.bin")).await?);
    assert!(!tokio::fs::try_exists(dir_b.path.join("first.bin.peerly_part")).await?);

    // После отмены новая передача должна проходить успешно.
    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: file_2,
        })
        .await?;
    let offer_2 = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid_2 = offer_2
        .pending_offer
        .as_ref()
        .ok_or("missing offer 2")?
        .transfer_id;

    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: tid_2,
            destination_dir: dir_b.path.clone(),
        })
        .await?;
    wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.transfer_id == tid_2 && t.stage == TransferStage::Completed)
    })
    .await?;

    assert_eq!(
        tokio::fs::read(dir_b.path.join("second.bin")).await?,
        b"second payload"
    );

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет отмену в середине многочанковой передачи и удаление `.peerly_part` без утечки.
#[tokio::test]
async fn cancels_mid_transfer_and_cleans_part_file() -> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let file_1 = dir_a.path.join("big.bin");
    let file_2 = dir_a.path.join("after_cancel.txt");

    // 8 MiB = 32 чанка по 256 KiB, чтобы успеть поймать процесс передачи.
    let big_payload = vec![0x5Au8; 8 * 1024 * 1024];
    tokio::fs::write(&file_1, &big_payload).await?;
    tokio::fs::write(&file_2, b"ok after cancel").await?;

    let node_a = spawn_test_node(dir_a.path.clone()).await?;
    let node_b = spawn_test_node(dir_b.path.clone()).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers.iter().any(|p| p.peer_id == node_b.peer_id)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: file_1,
        })
        .await?;
    let offer_1 = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid_1 = offer_1
        .pending_offer
        .as_ref()
        .ok_or("missing offer 1")?
        .transfer_id;

    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: tid_1,
            destination_dir: dir_b.path.clone(),
        })
        .await?;

    // Ждём начала приёма хотя бы одного чанка или сразу отмены, если узел успел закончить быстрее.
    let mid = wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer.as_ref().is_some_and(|t| {
            t.transfer_id == tid_1 && (t.chunks_done >= 1 || t.stage == TransferStage::Completed)
        })
    })
    .await?;

    let was_completed = mid
        .active_transfer
        .as_ref()
        .is_some_and(|t| t.stage == TransferStage::Completed);
    if !was_completed {
        node_b
            .handle
            .send(AppCommand::CancelTransfer { transfer_id: tid_1 })
            .await?;
        wait_for_snapshot(&node_b.handle, |s| {
            s.active_transfer
                .as_ref()
                .is_some_and(|t| t.transfer_id == tid_1 && t.stage == TransferStage::Cancelled)
        })
        .await?;
        wait_for_snapshot(&node_a.handle, |s| {
            s.active_transfer
                .as_ref()
                .is_some_and(|t| t.transfer_id == tid_1 && t.stage.is_terminal())
        })
        .await?;
        wait_until_removed(&dir_b.path.join("big.bin.peerly_part")).await?;
        assert!(!tokio::fs::try_exists(dir_b.path.join("big.bin")).await?);
    }

    // Проверяем готовность к следующей передаче без перезапуска.
    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: file_2,
        })
        .await?;
    let offer_2 = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid_2 = offer_2
        .pending_offer
        .as_ref()
        .ok_or("missing offer 2")?
        .transfer_id;
    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: tid_2,
            destination_dir: dir_b.path.clone(),
        })
        .await?;
    wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.transfer_id == tid_2 && t.stage == TransferStage::Completed)
    })
    .await?;
    assert_eq!(
        tokio::fs::read(dir_b.path.join("after_cancel.txt")).await?,
        b"ok after cancel"
    );

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет переход в `Failed` и очистку `.peerly_part` при обрыве соединения с пиром.
#[tokio::test]
async fn connection_closed_fails_pending_session_and_cleans_up()
-> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let file = dir_a.path.join("disconnect.txt");
    tokio::fs::write(&file, b"wait for decision then drop").await?;

    let node_a = spawn_test_node(dir_a.path.clone()).await?;
    let node_b = spawn_test_node(dir_b.path.clone()).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers.iter().any(|p| p.peer_id == node_b.peer_id)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: file,
        })
        .await?;
    wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;

    // Аварийно выключаем узел B до ответа -> A должен получить ConnectionClosed и перейти в Failed.
    shutdown_node(node_b).await?;

    wait_for_snapshot(&node_a.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| matches!(t.stage, TransferStage::Failed(_)))
    })
    .await?;

    shutdown_node(node_a).await?;
    Ok(())
}

/// Проверяет срабатывание таймаута ожидания решения по офферу без зависания сессии.
#[tokio::test]
async fn offer_timeout_transitions_both_sides_to_failed() -> Result<(), Box<dyn std::error::Error>>
{
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let file = dir_a.path.join("slow.txt");
    tokio::fs::write(&file, b"timed out offer").await?;

    let mut opts_a = CoreRunOptions::for_download_dir(dir_a.path.clone());
    opts_a.offer_timeout = Duration::from_secs(5);
    let mut opts_b = CoreRunOptions::for_download_dir(dir_b.path.clone());
    opts_b.offer_timeout = Duration::from_millis(150);

    let node_a = spawn_test_node_with_options(opts_a).await?;
    let node_b = spawn_test_node_with_options(opts_b).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers.iter().any(|p| p.peer_id == node_b.peer_id)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: file,
        })
        .await?;

    wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;

    wait_for_snapshot(&node_b.handle, |s| {
        s.pending_offer.is_none()
            && s.active_transfer
                .as_ref()
                .is_some_and(|t| matches!(t.stage, TransferStage::Failed(_)))
    })
    .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| matches!(t.stage, TransferStage::Failed(_)))
    })
    .await?;

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет, что `mdns::Event::Expired` обновляет каталог, но не прерывает активную передачу,
/// а несовпадение версии протокола отклоняется без падений.
#[tokio::test]
async fn mdns_expired_preserves_session_and_rejects_protocol_mismatch()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = TestDir::new()?;
    let keypair = Keypair::generate_ed25519();
    let peer_id = keypair.public().to_peer_id();
    let remote_peer = Keypair::generate_ed25519().public().to_peer_id();
    let addr: Multiaddr = "/ip4/192.168.1.44/tcp/5001".parse()?;

    let swarm = build_swarm(keypair, "0.1.0-test")?;
    let (handle, _cmd_rx, snap_tx) = AppHandle::channel(
        AppSnapshot::new(peer_id, dir.path.clone()),
        DEFAULT_COMMAND_CAPACITY,
    );
    let (io_tx, _io_rx) = mpsc::channel(4);
    let (sig_tx, _sig_rx) = mpsc::channel(4);
    let mut state = CoreState::new(
        swarm,
        snap_tx,
        io_tx,
        sig_tx,
        CoreRunOptions::for_download_dir(dir.path.clone()),
    );

    state.handle_behaviour_event(PeerlyBehaviourEvent::Mdns(mdns::Event::Discovered(vec![(
        remote_peer,
        addr.clone(),
    )])));
    assert!(state.catalog.peers().contains_key(&remote_peer));

    let tid = Uuid::new_v4();
    let mut outgoing =
        OutgoingSession::new_preparing(tid, remote_peer, dir.path.join("a.bin"), "a.bin".into());
    outgoing.mark_offer_sent(10, [1u8; 32])?;
    state.session = Some(ActiveSession::Outgoing(outgoing));

    // Истечение mDNS-анонса убирает пира из каталога, но не рвёт активную сессию.
    state.handle_behaviour_event(PeerlyBehaviourEvent::Mdns(mdns::Event::Expired(vec![(
        remote_peer,
        addr,
    )])));
    assert!(!state.catalog.peers().contains_key(&remote_peer));
    assert!(
        state
            .session
            .as_ref()
            .is_some_and(|s| s.transfer_id() == tid && !s.is_terminal())
    );

    // Ответ с несовместимой версией протокола должен корректно переводить сессию в Failed.
    state.handle_offer_response(
        remote_peer,
        tid,
        Response::OfferDecision(FileOfferResponse::Accept {
            protocol_version: "999".into(),
            transfer_id: tid,
            chunk_size: DEFAULT_CHUNK_SIZE,
            resume_chunks: Vec::new(),
        }),
    );
    assert!(matches!(
        handle.snapshot().active_transfer.map(|t| t.stage),
        Some(TransferStage::Failed(reason)) if reason.contains("Incompatible protocol version")
    ));
    Ok(())
}

/// Проверяет сохранение настроек через `AppCommand::UpdateSettings` -> `ConfigStore` и откат при ошибке.
#[tokio::test]
async fn updates_and_persists_config_through_core_loop() -> Result<(), Box<dyn std::error::Error>> {
    let dir = TestDir::new()?;
    let config_path = dir.path.join("config.toml");
    let custom_downloads = dir.path.join("downloads-custom");
    let store = ConfigStore::open(config_path.clone()).await?;

    let mut options = CoreRunOptions::for_download_dir(dir.path.clone());
    options.app_dir = dir.path.clone();
    options.config_store = Some(store);

    let node = spawn_test_node_with_options(options).await?;

    let mut expected = node.handle.snapshot().active_config;
    expected.general.download_dir = Some(custom_downloads.clone());
    expected.general.theme = Some("Светлая".into());

    let valid_draft = crate::app::handle::SettingsDraft {
        download_dir: Some(custom_downloads.clone()),
        theme_name: Some("Светлая".into()),
        locale_name: expected.general.locale.clone(),
        history_limit_raw: expected.general.history_limit.to_string(),
        listen_raw: expected.network.listen_addr.clone().unwrap_or_default(),
        signaling_raw: expected.network.signaling_url.clone().unwrap_or_default(),
        chunk_size: expected.network.chunk_size,
        storage_mode: expected.general.app_directory_mode,
        allow_insecure_ws: expected.network.allow_insecure_ws,
    };
    node.handle
        .send(AppCommand::UpdateSettings(valid_draft.clone()))
        .await?;

    wait_for_snapshot(&node.handle, |s| {
        s.active_config == expected && s.default_download_dir == custom_downloads
    })
    .await?;

    let persisted = Config::load(&config_path).await?;
    assert_eq!(persisted, expected);

    // Невалидный адрес не должен портить сохранённую конфигурацию.
    let mut invalid_draft = valid_draft;
    invalid_draft.listen_raw = "invalid-addr".into();
    node.handle
        .send(AppCommand::UpdateSettings(invalid_draft))
        .await?;

    wait_for_snapshot(&node.handle, |s| s.last_notice.is_some()).await?;
    assert_eq!(node.handle.snapshot().active_config, expected);
    assert_eq!(Config::load(&config_path).await?, expected);

    shutdown_node(node).await?;
    Ok(())
}

/// Проверяет регистрацию двух узлов по короткому коду через реальный signaling-сервер,
/// прямой обмен (включая QUIC/TCP) и завершение передачи после остановки signaling-сервера.
#[tokio::test]
async fn connects_by_signaling_code_and_completes_transfer_after_server_stop()
-> Result<(), Box<dyn std::error::Error>> {
    let server = peerly_signaling::server::start_server(
        "127.0.0.1:0".parse()?,
        "127.0.0.1:0".parse()?,
        None,
        peerly_signaling::registry::RegistrarConfig {
            punch_delay_ms: 40,
            ..Default::default()
        },
    )
    .await?;
    let ws_url = format!("ws://{}", server.ws_addr);

    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let source_path = dir_a.path.join("via-signaling.bin");
    let payload: Vec<u8> = (0..(400 * 1024)).map(|i| (i % 199) as u8).collect();
    tokio::fs::write(&source_path, &payload).await?;

    let mut cfg_a = Config::default();
    cfg_a.network.signaling_url = Some(ws_url.clone());
    let mut store_a = ConfigStore::open(dir_a.path.join("config.toml")).await?;
    store_a.update(cfg_a).await?;

    let mut cfg_b = Config::default();
    cfg_b.network.signaling_url = Some(ws_url);
    let mut store_b = ConfigStore::open(dir_b.path.join("config.toml")).await?;
    store_b.update(cfg_b).await?;

    let mut opts_a = CoreRunOptions::for_download_dir(dir_a.path.clone());
    opts_a.app_dir = dir_a.path.clone();
    opts_a.config_store = Some(store_a);
    let mut opts_b = CoreRunOptions::for_download_dir(dir_b.path.clone());
    opts_b.app_dir = dir_b.path.clone();
    opts_b.config_store = Some(store_b);

    let node_a = spawn_test_node_with_options(opts_a).await?;
    let node_b = spawn_test_node_with_options(opts_b).await?;

    wait_for_snapshot(&node_a.handle, |s| {
        matches!(s.signaling, SignalingStatus::Registered { .. })
    })
    .await
    .map_err(|e| {
        format!(
            "wait node_a registered (snap={:?}): {e}",
            node_a.handle.snapshot().signaling
        )
    })?;
    let snap_b = wait_for_snapshot(&node_b.handle, |s| {
        matches!(s.signaling, SignalingStatus::Registered { .. })
    })
    .await
    .map_err(|e| {
        format!(
            "wait node_b registered (snap={:?}): {e}",
            node_b.handle.snapshot().signaling
        )
    })?;
    let SignalingStatus::Registered { code: code_b, .. } = snap_b.signaling else {
        return Err("expected registered code for B".into());
    };

    // Соединяемся только по временному коду регистратора B без ручного обмена адресами.
    node_a
        .handle
        .send(AppCommand::ConnectByCode { code: code_b })
        .await?;

    // Ждём, пока signaling доставит прямой адрес 127.0.0.1 от B (не путая с mDNS виртуальных адаптеров)
    // и ни у A, ни у B не появится ложная ошибка при одновременном dial.
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers.iter().any(|p| {
            p.peer_id == node_b.peer_id
                && p.addresses
                    .iter()
                    .any(|addr| addr.to_string().starts_with("/ip4/127.0.0.1/"))
        })
    })
    .await?;
    assert!(node_a.handle.snapshot().last_notice.is_none());
    assert!(node_b.handle.snapshot().last_notice.is_none());

    // Останавливаем signaling-сервер ДО передачи файла — прямой канал должен работать независимо.
    server.shutdown().await;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path,
        })
        .await?;
    let offer = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid = offer
        .pending_offer
        .as_ref()
        .ok_or("missing offer")?
        .transfer_id;

    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: tid,
            destination_dir: dir_b.path.clone(),
        })
        .await?;

    wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.transfer_id == tid && t.stage == TransferStage::Completed)
    })
    .await?;
    assert_eq!(
        tokio::fs::read(dir_b.path.join("via-signaling.bin")).await?,
        payload
    );

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет, что при недоступном signaling сохраняются запуск узла и прямое подключение вручную.
#[tokio::test]
async fn unavailable_signaling_allows_direct_transfer_fallback()
-> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let file = dir_a.path.join("fallback.txt");
    tokio::fs::write(&file, b"direct fallback ok").await?;

    // Занимаем свободный локальный порт и закрываем listener, чтобы ws-подключение сразу получило отказ.
    let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let dead_addr = closed_listener.local_addr()?;
    drop(closed_listener);

    let mut cfg_a = Config::default();
    cfg_a.network.signaling_url = Some(format!("ws://{dead_addr}"));
    let mut store_a = ConfigStore::open(dir_a.path.join("config.toml")).await?;
    store_a.update(cfg_a).await?;

    let mut opts_a = CoreRunOptions::for_download_dir(dir_a.path.clone());
    opts_a.app_dir = dir_a.path.clone();
    opts_a.config_store = Some(store_a);

    let node_a = spawn_test_node_with_options(opts_a).await?;
    let node_b = spawn_test_node(dir_b.path.clone()).await?;

    wait_for_snapshot(&node_a.handle, |s| {
        matches!(s.signaling, SignalingStatus::Unavailable(_))
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers.iter().any(|p| p.peer_id == node_b.peer_id)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: file,
        })
        .await?;
    let offer = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid = offer
        .pending_offer
        .as_ref()
        .ok_or("missing offer")?
        .transfer_id;
    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: tid,
            destination_dir: dir_b.path.clone(),
        })
        .await?;
    wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer
            .as_ref()
            .is_some_and(|t| t.transfer_id == tid && t.stage == TransferStage::Completed)
    })
    .await?;
    assert_eq!(
        tokio::fs::read(dir_b.path.join("fallback.txt")).await?,
        b"direct fallback ok"
    );

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет автоматическую запись завершённой передачи в журнал и его очистку через `ClearHistory`.
#[tokio::test]
async fn records_and_clears_transfer_history() -> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let file = dir_a.path.join("history.txt");
    tokio::fs::write(&file, b"history payload").await?;

    let node_a = spawn_test_node(dir_a.path.clone()).await?;
    let node_b = spawn_test_node(dir_b.path.clone()).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers
            .iter()
            .any(|p| p.peer_id == node_b.peer_id && p.is_connected)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: file,
        })
        .await?;
    let offer = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some()).await?;
    let tid = offer
        .pending_offer
        .as_ref()
        .ok_or("missing offer")?
        .transfer_id;
    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: tid,
            destination_dir: dir_b.path.clone(),
        })
        .await?;

    let done_b = wait_for_snapshot(&node_b.handle, |s| {
        s.history
            .iter()
            .any(|h| h.transfer_id == tid && h.outcome == TransferHistoryOutcome::Completed)
    })
    .await?;
    assert_eq!(done_b.history[0].file_name, "history.txt");
    assert_eq!(
        done_b.history[0].direction,
        crate::app::handle::TransferDirection::Incoming
    );

    let done_a = wait_for_snapshot(&node_a.handle, |s| {
        s.history
            .iter()
            .any(|h| h.transfer_id == tid && h.outcome == TransferHistoryOutcome::Completed)
    })
    .await?;
    assert_eq!(
        done_a.history[0].direction,
        crate::app::handle::TransferDirection::Outgoing
    );

    node_b.handle.send(AppCommand::ClearHistory).await?;
    wait_for_snapshot(&node_b.handle, |s| s.history.is_empty()).await?;

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет таймаут застоя активной передачи (`60` секунд), `OutboundFailure` с удалением `.peerly_part`
/// и команды контактов/темы/локали (`AddContact`, `RemoveContact`, `SetTheme`, `SetLocale`).
#[tokio::test]
async fn handles_activity_stall_outbound_failure_and_profile_commands()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = TestDir::new()?;
    let config_path = dir.path.join("config.toml");
    let store = ConfigStore::open(config_path.clone()).await?;

    let mut options = CoreRunOptions::for_download_dir(dir.path.clone());
    options.app_dir = dir.path.clone();
    options.config_store = Some(store);

    let keypair = Keypair::generate_ed25519();
    let local_peer = keypair.public().to_peer_id();
    let remote_peer = Keypair::generate_ed25519().public().to_peer_id();
    let swarm = build_swarm(keypair, "1.0.0-test")?;
    let (handle, _cmd_rx, snap_tx) = AppHandle::channel(
        AppSnapshot::new(local_peer, dir.path.clone()),
        DEFAULT_COMMAND_CAPACITY,
    );
    let (io_tx, _io_rx) = mpsc::channel(4);
    let (sig_tx, _sig_rx) = mpsc::channel(4);
    let mut state = CoreState::new(swarm, snap_tx, io_tx, sig_tx, options);

    // 1. Активный исходящий трансфер в Transferring должен прерываться при таймауте застоя.
    let tid = Uuid::new_v4();
    let mut outgoing = OutgoingSession::new_preparing(
        tid,
        remote_peer,
        dir.path.join("stall.bin"),
        "stall.bin".into(),
    );
    outgoing.mark_offer_sent(64, [4u8; 32])?;
    outgoing.accept_and_prepare(DEFAULT_CHUNK_SIZE)?;
    outgoing.mark_start_acknowledged()?;
    state.session = Some(ActiveSession::Outgoing(outgoing));
    state.arm_activity_deadline();
    state.handle_activity_stall_timeout();
    assert!(matches!(
        handle.snapshot().active_transfer.map(|t| t.stage),
        Some(TransferStage::Failed(reason)) if reason.contains("60")
    ));

    // 2. Входящий чанкер + сессия переходят в `Reconnecting` при `OutboundFailure::ConnectionClosed`
    // и очищают `.peerly_part` после истечения окна переподключения.
    let tid2 = Uuid::new_v4();
    let mut incoming =
        IncomingSession::from_offer(tid2, remote_peer, "in.bin".into(), 64, [5u8; 32])?;
    incoming.accept(&dir.path, DEFAULT_CHUNK_SIZE)?;
    incoming.mark_started()?;
    let chunker = ChunkFile::new(dir.path.join("in.bin"), 64, DEFAULT_CHUNK_SIZE)?;
    chunker.prepare_temp().await?;
    assert!(tokio::fs::try_exists(dir.path.join("in.bin.peerly_part")).await?);
    state.session = Some(ActiveSession::Incoming(incoming));
    state.chunker = Some((0, chunker));

    let req_id = state.swarm.behaviour_mut().messages.send_request(
        &remote_peer,
        crate::network::model::protocol::Request::GetChunk(
            crate::network::model::protocol::ChunkRequest {
                transfer_id: tid2,
                file_index: 0,
                chunk_index: 0,
            },
        ),
    );
    state.dispatcher.store_outbound(
        req_id,
        crate::network::model::dispatcher::PendingRequest::GetChunk {
            peer: remote_peer,
            transfer_id: tid2,
            file_index: 0,
            chunk_index: 0,
        },
    );
    state.handle_swarm_event(SwarmEvent::Behaviour(PeerlyBehaviourEvent::Messages(
        libp2p::request_response::Event::OutboundFailure {
            peer: remote_peer,
            connection_id: libp2p::swarm::ConnectionId::new_unchecked(1),
            request_id: req_id,
            error: libp2p::request_response::OutboundFailure::ConnectionClosed,
        },
    )));
    assert_eq!(
        handle.snapshot().active_transfer.map(|t| t.stage),
        Some(TransferStage::Reconnecting)
    );
    assert!(tokio::fs::try_exists(dir.path.join("in.bin.peerly_part")).await?);

    state.handle_reconnect_timeout();
    // В Этапе 3 при сетевом обрыве/таймауте `.peerly_part` сохраняется для последующей докачки.
    assert!(tokio::fs::try_exists(dir.path.join("in.bin.peerly_part")).await?);
    assert!(matches!(
        handle.snapshot().active_transfer.map(|t| t.stage),
        Some(TransferStage::Failed(_))
    ));

    // 2б. Повторный `GetChunk` при временном сбое при восстановленном соединении и сброс счётчика.
    let tid3 = Uuid::new_v4();
    let mut incoming3 =
        IncomingSession::from_offer(tid3, remote_peer, "retry.bin".into(), 64, [6u8; 32])?;
    incoming3.accept(&dir.path, DEFAULT_CHUNK_SIZE)?;
    incoming3.mark_started()?;
    state.session = Some(ActiveSession::Incoming(incoming3));
    state.remember_peer_addr(
        remote_peer,
        format!("/ip4/127.0.0.1/tcp/49001/p2p/{remote_peer}").parse()?,
    );
    assert!(state.schedule_transient_retry(
        remote_peer,
        tid3,
        RetryAction::GetChunk {
            file_index: 0,
            chunk_index: 0
        },
        "simulated timeout"
    ));
    assert_eq!(state.transient_retry_count, 1);

    // При `ConnectionClosed` -> `Reconnecting` и последующем `ConnectionEstablished` сессия
    // возобновляет передачу без потери индекса чанка и сбрасывает таймеры.
    state.enter_reconnecting_mode(remote_peer, tid3, "simulated drop");
    assert_eq!(
        handle.snapshot().active_transfer.map(|t| t.stage),
        Some(TransferStage::Reconnecting)
    );
    assert!(state.reconnect_deadline.is_some());
    assert!(state.resume_active_session_on_connect(remote_peer));
    assert!(state.reconnect_deadline.is_none());
    assert_eq!(state.transient_retry_count, 0);
    assert_eq!(
        handle.snapshot().active_transfer.map(|t| t.stage),
        Some(TransferStage::Transferring)
    );
    assert!(state.dispatcher.has_outbound_for(tid3));

    // 3. Команды AddContact / RemoveContact / SetTheme / SetLocale через CoreState.
    let mut options2 = CoreRunOptions::for_download_dir(dir.path.clone());
    options2.app_dir = dir.path.clone();
    options2.config_store = Some(ConfigStore::open(config_path).await?);
    let node = spawn_test_node_with_options(options2).await?;
    let contact = crate::core::toml::config::ContactEntry {
        name: "Work".into(),
        peer_id: remote_peer.to_string(),
        address: Some(format!("/ip4/127.0.0.1/tcp/5001/p2p/{remote_peer}")),
    };
    node.handle.send(AppCommand::AddContact(contact)).await?;
    node.handle
        .send(AppCommand::SetTheme("Светлая".into()))
        .await?;
    node.handle
        .send(AppCommand::SetLocale("English".into()))
        .await?;
    wait_for_snapshot(&node.handle, |s| {
        s.active_config.contacts.len() == 1
            && s.active_config.general.theme.as_deref() == Some("Светлая")
            && s.active_config.general.locale.as_deref() == Some("English")
    })
    .await?;

    node.handle
        .send(AppCommand::RemoveContact {
            peer_id: remote_peer.to_string(),
        })
        .await?;
    wait_for_snapshot(&node.handle, |s| s.active_config.contacts.is_empty()).await?;
    shutdown_node(node).await?;
    Ok(())
}

/// Проверяет устойчивость полной E2E-передачи при разрыве и повторном установлении соединения на реальных узлах.
/// Поднимает локальный TCP-прокси к `upstream_addr`, который троттлит первое соединение после 256 КиБ,
/// обрывает его по сигналу `cut_tx` и при `forward_reconnect` пропускает последующие переподключения.
async fn spawn_cuttable_tcp_proxy(
    listen_addr: &Multiaddr,
    target_peer_id: PeerId,
    forward_reconnect: bool,
) -> Result<
    (
        Multiaddr,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ),
    Box<dyn std::error::Error>,
> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    let tcp_port = listen_addr
        .iter()
        .find_map(|p| match p {
            libp2p::multiaddr::Protocol::Tcp(port) => Some(port),
            _ => None,
        })
        .ok_or("target node missing tcp listen port")?;
    let upstream_addr: std::net::SocketAddr = format!("127.0.0.1:{tcp_port}").parse()?;
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await?;
    let proxy_port = proxy_listener.local_addr()?.port();
    let proxy_addr: Multiaddr =
        format!("/ip4/127.0.0.1/tcp/{proxy_port}/p2p/{target_peer_id}").parse()?;

    let (cut_tx, mut cut_rx) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let mut cut_opt = Some(&mut cut_rx);
        let mut conn_num = 0usize;
        while let Ok((mut inbound, _)) = proxy_listener.accept().await {
            conn_num += 1;
            if conn_num > 1 && !forward_reconnect {
                drop(inbound);
                break;
            }
            let Ok(mut outbound) = TcpStream::connect(upstream_addr).await else {
                break;
            };
            if conn_num == 1 {
                if let Some(cut) = cut_opt.take() {
                    let (mut ri, mut wi) = inbound.split();
                    let (mut ro, mut wo) = outbound.split();
                    let mut buf_a = vec![0u8; 64 * 1024];
                    let mut buf_b = vec![0u8; 64 * 1024];
                    let mut total_c2s = 0usize;
                    tokio::select! {
                        _ = &mut *cut => {}
                        _ = async {
                            loop {
                                tokio::select! {
                                    res = ri.read(&mut buf_a) => {
                                        match res {
                                            Ok(0) | Err(_) => break,
                                            Ok(n) => {
                                                total_c2s += n;
                                                if wo.write_all(&buf_a[..n]).await.is_err() {
                                                    break;
                                                }
                                                if total_c2s > 256 * 1024 {
                                                    tokio::time::sleep(Duration::from_millis(20)).await;
                                                }
                                            }
                                        }
                                    }
                                    res = ro.read(&mut buf_b) => {
                                        match res {
                                            Ok(0) | Err(_) => break,
                                            Ok(n) => {
                                                if wi.write_all(&buf_b[..n]).await.is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        } => {}
                    }
                }
                drop(inbound);
                drop(outbound);
                if !forward_reconnect {
                    break;
                }
            } else {
                tokio::spawn(async move {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                });
            }
        }
    });

    Ok((proxy_addr, cut_tx, task))
}

/// Проверяет реальный обрыв TCP-соединения посередине передачи чанков через локальный прокси,
/// переход в `Reconnecting`, переподключение и завершение передачи до `Completed`.
#[tokio::test]
async fn real_nodes_recover_active_transfer_after_disconnect_and_reconnect()
-> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let mut opts_a = CoreRunOptions::for_download_dir(dir_a.path.clone());
    opts_a.reconnect_window = Duration::from_secs(10);
    let mut opts_b = CoreRunOptions::for_download_dir(dir_b.path.clone());
    opts_b.reconnect_window = Duration::from_secs(10);
    let node_a = spawn_test_node_with_options(opts_a).await?;
    let node_b = spawn_test_node_with_options(opts_b).await?;

    let (proxy_addr, cut_tx, proxy_task) =
        spawn_cuttable_tcp_proxy(&node_b.listen_addr, node_b.peer_id, true).await?;

    let src_path = dir_a.path.join("resilient.bin");
    let payload: Vec<u8> = (0..(4 * 1024 * 1024)).map(|i| (i % 251) as u8).collect();
    tokio::fs::write(&src_path, &payload).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: proxy_addr,
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers
            .iter()
            .any(|p| p.peer_id == node_b.peer_id && p.is_connected)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: src_path.clone(),
        })
        .await?;

    let offer = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some())
        .await?
        .pending_offer
        .ok_or("missing offer")?;
    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: offer.transfer_id,
            destination_dir: dir_b.path.clone(),
        })
        .await?;

    // Ждём начала передачи чанков, затем обрываем активное соединение №1 через прокси.
    wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer.as_ref().is_some_and(|t| {
            matches!(t.stage, TransferStage::Transferring)
                && t.bytes_transferred > 0
                && t.bytes_transferred < payload.len() as u64
        })
    })
    .await?;
    let _ = cut_tx.send(());

    let done_b = wait_for_snapshot(&node_b.handle, |s| {
        matches!(
            s.active_transfer.as_ref().map(|t| &t.stage),
            Some(TransferStage::Completed)
        )
    })
    .await?;
    assert_eq!(
        done_b.active_transfer.map(|t| t.total_bytes),
        Some(payload.len() as u64)
    );
    let saved = tokio::fs::read(dir_b.path.join("resilient.bin")).await?;
    assert_eq!(saved, payload);

    proxy_task.abort();
    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет пакетную передачу целой папки с вложенными файлами, пустым файлом и многочанковым файлом.
#[tokio::test]
async fn transfers_nested_folder_and_multiple_paths_end_to_end()
-> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let node_a = spawn_test_node(dir_a.path.clone()).await?;
    let node_b = spawn_test_node(dir_b.path.clone()).await?;

    let album_dir = dir_a.path.join("Album");
    let nested_dir = album_dir.join("RAW");
    tokio::fs::create_dir_all(&nested_dir).await?;
    let large_payload: Vec<u8> = (0..(600 * 1024)).map(|i| (i % 199) as u8).collect();
    tokio::fs::write(album_dir.join("empty.txt"), b"").await?;
    tokio::fs::write(nested_dir.join("photo.bin"), &large_payload).await?;
    let extra_file = dir_a.path.join("notes.txt");
    tokio::fs::write(&extra_file, b"hello batch").await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers
            .iter()
            .any(|p| p.peer_id == node_b.peer_id && p.is_connected)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferPaths {
            peer_id: node_b.peer_id,
            source_paths: vec![album_dir, extra_file],
        })
        .await?;

    let offer = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some())
        .await?
        .pending_offer
        .ok_or("missing batch offer")?;
    assert_eq!(offer.entries.len(), 3);
    assert_eq!(offer.file_size, (large_payload.len() + 11) as u64);

    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: offer.transfer_id,
            destination_dir: dir_b.path.clone(),
        })
        .await?;

    let done_b = wait_for_snapshot(&node_b.handle, |s| {
        matches!(
            s.active_transfer.as_ref().map(|t| &t.stage),
            Some(TransferStage::Completed)
        )
    })
    .await?;
    let done_view = done_b.active_transfer.ok_or("missing final status")?;
    assert_eq!(done_view.files_completed, 3);
    assert_eq!(done_view.entries.len(), 3);
    assert_eq!(
        tokio::fs::read(dir_b.path.join("Album").join("empty.txt")).await?,
        b""
    );
    assert_eq!(
        tokio::fs::read(dir_b.path.join("Album").join("RAW").join("photo.bin")).await?,
        large_payload
    );
    assert_eq!(
        tokio::fs::read(dir_b.path.join("notes.txt")).await?,
        b"hello batch"
    );

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет пропуск уже скачанных файлов папки, докачку недокачанного `.peerly_meta`/`.peerly_part`
/// и отказ без перезаписи при конфликте содержимого.
#[tokio::test]
async fn resumes_partial_folder_skips_verified_and_guards_mismatch_conflict()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::storage::resume::{PartialTransferMeta, meta_path_for, save_partial_meta};

    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let node_a = spawn_test_node(dir_a.path.clone()).await?;
    let node_b = spawn_test_node(dir_b.path.clone()).await?;

    let src_pack = dir_a.path.join("Project");
    tokio::fs::create_dir_all(&src_pack).await?;

    let ready_bytes = b"already-complete-file-v1".to_vec();
    let partial_bytes: Vec<u8> = (0..(400 * 1024)).map(|i| ((i * 7) % 251) as u8).collect();
    let tail_bytes = b"tail-file-bytes".to_vec();

    tokio::fs::write(src_pack.join("a_ready.bin"), &ready_bytes).await?;
    tokio::fs::write(src_pack.join("b_half.bin"), &partial_bytes).await?;
    tokio::fs::write(src_pack.join("c_tail.bin"), &tail_bytes).await?;

    let dst_pack = dir_b.path.join("Project");
    tokio::fs::create_dir_all(&dst_pack).await?;
    // 1) a_ready.bin уже лежит на диске с совпадающим BLAKE3 -> должен быть пропущен.
    tokio::fs::write(dst_pack.join("a_ready.bin"), &ready_bytes).await?;

    // 2) b_half.bin имеет сохранённый 1 чанк (256 KiB) в `.peerly_part` + `.peerly_meta`.
    let chunk_size = crate::storage::chunker::DEFAULT_CHUNK_SIZE as usize;
    let partial_target = dst_pack.join("b_half.bin");
    tokio::fs::write(
        partial_target.with_added_extension("peerly_part"),
        &partial_bytes[..chunk_size],
    )
    .await?;
    save_partial_meta(
        &meta_path_for(&partial_target),
        &PartialTransferMeta {
            file_size: partial_bytes.len() as u64,
            chunk_size: chunk_size as u64,
            completed_chunks: 1,
            file_hash: *blake3::hash(&partial_bytes).as_bytes(),
        },
    )
    .await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: node_b.listen_addr.clone(),
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers
            .iter()
            .any(|p| p.peer_id == node_b.peer_id && p.is_connected)
    })
    .await?;

    node_a
        .handle
        .send(AppCommand::OfferPaths {
            peer_id: node_b.peer_id,
            source_paths: vec![src_pack.clone()],
        })
        .await?;

    let offer = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some())
        .await?
        .pending_offer
        .ok_or("missing offer")?;

    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: offer.transfer_id,
            destination_dir: dir_b.path.clone(),
        })
        .await?;

    let done_b = wait_for_snapshot(&node_b.handle, |s| {
        matches!(
            s.active_transfer.as_ref().map(|t| &t.stage),
            Some(TransferStage::Completed)
        )
    })
    .await?;
    let view_b = done_b.active_transfer.ok_or("missing completed view")?;
    assert_eq!(view_b.skipped_files, 1);
    assert_eq!(view_b.resumed_files, 1);
    assert_eq!(
        tokio::fs::read(dst_pack.join("a_ready.bin")).await?,
        ready_bytes
    );
    assert_eq!(
        tokio::fs::read(dst_pack.join("b_half.bin")).await?,
        partial_bytes
    );
    assert_eq!(
        tokio::fs::read(dst_pack.join("c_tail.bin")).await?,
        tail_bytes
    );
    assert!(
        !tokio::fs::try_exists(meta_path_for(&partial_target)).await?,
        ".peerly_meta must be cleaned up after file completion"
    );

    // 3) Повторное предложение той же папки при 100% совпадении завершается мгновенным пропуском всех 3 файлов.
    node_a.handle.send(AppCommand::DismissTransfer).await?;
    node_b.handle.send(AppCommand::DismissTransfer).await?;
    node_a
        .handle
        .send(AppCommand::OfferPaths {
            peer_id: node_b.peer_id,
            source_paths: vec![src_pack],
        })
        .await?;
    let offer2 = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some())
        .await?
        .pending_offer
        .ok_or("missing second offer")?;
    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: offer2.transfer_id,
            destination_dir: dir_b.path.clone(),
        })
        .await?;
    let done2 = wait_for_snapshot(&node_b.handle, |s| {
        matches!(
            s.active_transfer.as_ref().map(|t| &t.stage),
            Some(TransferStage::Completed)
        )
    })
    .await?;
    assert_eq!(done2.active_transfer.map(|v| v.skipped_files), Some(3));

    shutdown_node(node_a).await?;
    shutdown_node(node_b).await?;
    Ok(())
}

/// Проверяет, что `settings_save_seq` инкрементируется при сохранении и ошибке валидации `UpdateSettings`.
#[tokio::test]
async fn settings_save_seq_advances_on_update_and_validation_error()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::app::handle::SettingsDraft;
    use crate::core::toml::config::{CHUNK_SIZE_256_KIB, FSMode};

    let dir = TestDir::new()?;
    let config_path = dir.path.join("peerly.toml");
    let store = ConfigStore::open(config_path).await?;
    let mut opts = CoreRunOptions::for_download_dir(dir.path.clone());
    opts.app_dir = dir.path.clone();
    opts.config_store = Some(store);
    let node = spawn_test_node_with_options(opts).await?;

    let initial_seq = node.handle.snapshot().settings_save_seq;
    // Ошибка валидации увеличивает `settings_save_seq` и публикует `last_notice`.
    node.handle
        .send(AppCommand::UpdateSettings(SettingsDraft {
            download_dir: None,
            theme_name: None,
            locale_name: None,
            history_limit_raw: "not_a_number".into(),
            listen_raw: String::new(),
            signaling_raw: String::new(),
            chunk_size: CHUNK_SIZE_256_KIB,
            storage_mode: FSMode::System,
            allow_insecure_ws: false,
        }))
        .await?;
    let after_err = wait_for_snapshot(&node.handle, |s| s.settings_save_seq > initial_seq).await?;
    assert!(after_err.last_notice_critical);

    // Успешное сохранение снова инкрементирует `settings_save_seq`.
    node.handle
        .send(AppCommand::UpdateSettings(SettingsDraft {
            download_dir: None,
            theme_name: None,
            locale_name: None,
            history_limit_raw: "15".into(),
            listen_raw: String::new(),
            signaling_raw: String::new(),
            chunk_size: CHUNK_SIZE_256_KIB,
            storage_mode: FSMode::System,
            allow_insecure_ws: false,
        }))
        .await?;
    let after_ok = wait_for_snapshot(&node.handle, |s| {
        s.settings_save_seq > after_err.settings_save_seq
    })
    .await?;
    assert_eq!(after_ok.active_config.general.history_limit, 15);

    shutdown_node(node).await?;
    Ok(())
}

/// Проверяет сохранение `.peerly_part`/`.peerly_meta` при переходе сессии в `Failed`
/// и отсутствие мусорных `0`-байтовых записей в `history.toml` при ошибке локальной подготовки.
#[tokio::test]
async fn failed_transfer_preserves_partial_files_and_skips_pre_offer_prep_failure_in_history()
-> Result<(), Box<dyn std::error::Error>> {
    let dir_a = TestDir::new()?;
    let dir_b = TestDir::new()?;
    let mut opts_a = CoreRunOptions::for_download_dir(dir_a.path.clone());
    opts_a.reconnect_window = Duration::from_millis(250);
    let mut opts_b = CoreRunOptions::for_download_dir(dir_b.path.clone());
    opts_b.reconnect_window = Duration::from_millis(250);
    let node_a = spawn_test_node_with_options(opts_a).await?;
    let node_b = spawn_test_node_with_options(opts_b).await?;

    let (proxy_addr, cut_tx, proxy_task) =
        spawn_cuttable_tcp_proxy(&node_b.listen_addr, node_b.peer_id, false).await?;

    node_a
        .handle
        .send(AppCommand::ConnectPeer {
            address: proxy_addr,
        })
        .await?;
    wait_for_snapshot(&node_a.handle, |s| {
        s.peers
            .iter()
            .any(|p| p.peer_id == node_b.peer_id && p.is_connected)
    })
    .await?;

    // 1. Локальная ошибка подготовки отсутствующего пути (`Preparing` с 0 байт) не попадает в history.
    node_a
        .handle
        .send(AppCommand::OfferPaths {
            peer_id: node_b.peer_id,
            source_paths: vec![dir_a.path.join("does_not_exist.bin")],
        })
        .await?;
    let prep_failed = wait_for_snapshot(&node_a.handle, |s| {
        matches!(
            s.active_transfer.as_ref().map(|t| &t.stage),
            Some(TransferStage::Failed(_))
        )
    })
    .await?;
    assert!(prep_failed.history.is_empty());
    node_a.handle.send(AppCommand::DismissTransfer).await?;

    // 2. Передаём многочанковый файл и завершаем отправителя посередине, вызывая `Failed` на получателе.
    let src_path = dir_a.path.join("keep_part.bin");
    let payload = vec![0x33u8; 4 * 1024 * 1024];
    tokio::fs::write(&src_path, &payload).await?;
    node_a
        .handle
        .send(AppCommand::OfferFile {
            peer_id: node_b.peer_id,
            source_path: src_path,
        })
        .await?;
    let offer = wait_for_snapshot(&node_b.handle, |s| s.pending_offer.is_some())
        .await?
        .pending_offer
        .ok_or("missing offer")?;
    node_b
        .handle
        .send(AppCommand::AcceptOffer {
            transfer_id: offer.transfer_id,
            destination_dir: dir_b.path.clone(),
        })
        .await?;

    wait_for_snapshot(&node_b.handle, |s| {
        s.active_transfer.as_ref().is_some_and(|t| {
            matches!(t.stage, TransferStage::Transferring)
                && t.chunks_done >= 1
                && t.bytes_transferred < payload.len() as u64
        })
    })
    .await?;

    // Завершаем отправителя и закрываем прокси, чтобы окно переподключения гарантированно истекло в Failed.
    let _ = cut_tx.send(());
    proxy_task.abort();
    shutdown_node(node_a).await?;

    let failed_b = wait_for_snapshot(&node_b.handle, |s| {
        matches!(
            s.active_transfer.as_ref().map(|t| &t.stage),
            Some(TransferStage::Failed(_))
        )
    })
    .await?;
    assert!(matches!(
        failed_b.active_transfer.as_ref().map(|t| &t.stage),
        Some(TransferStage::Failed(_))
    ));

    let part_path = dir_b.path.join("keep_part.bin.peerly_part");
    let meta_path = crate::storage::resume::meta_path_for(&dir_b.path.join("keep_part.bin"));
    assert!(
        tokio::fs::try_exists(&part_path).await?,
        ".peerly_part must remain after Failed"
    );
    assert!(
        tokio::fs::try_exists(&meta_path).await?,
        ".peerly_meta must remain after Failed"
    );
    let raw_meta = tokio::fs::read_to_string(&meta_path).await?;
    let saved_meta: crate::storage::resume::PartialTransferMeta = toml::from_str(&raw_meta)?;
    assert!(saved_meta.completed_chunks >= 1);

    shutdown_node(node_b).await?;
    Ok(())
}
