#![forbid(unsafe_code)]
// В release-сборке на Windows скрываем консольное окно при запуске двойным кликом, сохраняя вывод в debug-разработке.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

extern crate gpui_kit as gpui;

#[cfg(test)]
mod test_utils;

mod app;
mod cli;
mod core;
mod errors;
mod gui;
mod identity;
mod network;
mod storage;

use app::handle::{
    AppCommand, AppHandle, AppSnapshot, DEFAULT_COMMAND_CAPACITY, resolve_effective_download_dir,
};
use clap::Parser;
use core::{
    log, paths,
    toml::config::{Config, ConfigStore, has_relay_component},
};
use identity::Identity;
use libp2p::{Multiaddr, Swarm, multiaddr::Protocol};
use network::{
    event_loop::CoreRunOptions,
    swarm::{self, PeerlyBehaviour, REQUEST_TIMEOUT},
};
use std::{io::IsTerminal, path::Path};

/// Локальный TCP-адрес прослушивания по умолчанию (`0.0.0.0` для LAN/UPnP и localhost).
const DEFAULT_LISTEN_ADDR: &str = "/ip4/0.0.0.0/tcp/0";

fn main() -> Result<(), errors::PeerlyError> {
    let args = cli::Args::parse();
    let env_config = std::env::var_os("PEERLY_CONFIG");
    let config_path = paths::AppPaths::resolve_config_path(
        args.config.as_deref(),
        env_config.as_deref(),
        args.data_dir.as_deref(),
    )?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|source| errors::App::RuntimeInit { source })?;

    let config_store = runtime.block_on(ConfigStore::open(config_path.clone()))?;
    let initial_config = config_store.current();

    let dirs = match args.data_dir {
        Some(dir) => paths::AppPaths::from_dir(dir)?,
        None => paths::AppPaths::from_mode(initial_config.general.app_directory_mode)?,
    };
    let version = env!("CARGO_PKG_VERSION");
    // При запуске GUI/CLI без прикреплённого терминала пишем логи только в файл, без слоя stderr.
    let stderr_is_terminal = std::io::stderr().is_terminal();
    let _guard =
        log::initialize_logger(&dirs.app_logs_dir, stderr_is_terminal, stderr_is_terminal)?;

    tracing::info!(
        data_dir = %dirs.app_dir.display(),
        config_path = %config_path.display(),
        "Application initialized"
    );

    let identity = load_or_create_identity(&dirs.app_dir)?;
    tracing::info!(peer_id = %identity.peer_id(), "Identity loaded");
    let (keypair, local_peer_id) = identity.into_parts();
    let signaling_keypair = keypair.clone();

    // Входим в Tokio runtime до build_swarm, так как mdns::tokio::Behaviour требует активный reactor.
    let rt_guard = runtime.enter();
    let mut swarm = swarm::build_swarm(keypair, version)?;
    bind_swarm_listeners(&mut swarm, args.listen, &initial_config)?;
    let initial_notice = dial_initial_peer(&mut swarm, args.connect, &initial_config)?;

    let download_dir = resolve_effective_download_dir(&initial_config, &dirs.app_dir);
    let mut initial_snapshot =
        AppSnapshot::new(local_peer_id, download_dir.clone()).with_config(initial_config.clone());
    initial_snapshot.last_notice = initial_notice.clone();
    let (handle, commands_rx, snapshots_tx) =
        AppHandle::channel(initial_snapshot, DEFAULT_COMMAND_CAPACITY);

    let core_task = runtime.spawn(network::event_loop::run_with_options(
        swarm,
        commands_rx,
        snapshots_tx,
        CoreRunOptions {
            app_dir: dirs.app_dir.clone(),
            default_download_dir: download_dir,
            config_store: Some(config_store),
            initial_notice,
            signaling_keypair: Some(signaling_keypair),
            offer_timeout: REQUEST_TIMEOUT,
            reconnect_window: network::event_loop::RECONNECT_GRACE_WINDOW,
            enable_upnp: true,
        },
    ));
    drop(rt_guard);

    run_interface_and_wait_core(
        &runtime,
        args.headless,
        handle,
        &dirs.app_dir,
        initial_config,
        core_task,
    );
    Ok(())
}

/// Загружает существующую криптографическую идентичность из `identity.key` или создаёт новую.
fn load_or_create_identity(app_dir: &Path) -> Result<Identity, errors::PeerlyError> {
    tracing::info!("Checking for an existing Identity...");
    let identity_path = app_dir.join("identity.key");
    let exists = identity_path
        .try_exists()
        .map_err(|source| errors::FileSystem::Metadata {
            path: identity_path,
            source,
        })?;
    if exists {
        Identity::get(app_dir)
    } else {
        Identity::new(app_dir)
    }
}

/// Открывает основной TCP/QUIC сокет прослушивания и дополнительный QUIC-сокет на том же IP.
fn bind_swarm_listeners(
    swarm: &mut Swarm<PeerlyBehaviour>,
    cli_listen: Option<Multiaddr>,
    config: &Config,
) -> Result<(), errors::PeerlyError> {
    let listen_addr = match cli_listen {
        Some(addr) => {
            if has_relay_component(&addr) {
                return Err(errors::Network::Listen(
                    "relay listen addresses (p2p-circuit) are not supported".into(),
                )
                .into());
            }
            addr
        }
        None => match &config.network.listen_addr {
            Some(raw) => {
                let parsed = raw
                    .trim()
                    .parse::<Multiaddr>()
                    .map_err(|err| errors::Network::Listen(err.into()))?;
                if has_relay_component(&parsed) {
                    return Err(errors::Network::Listen(
                        "relay listen addresses (p2p-circuit) are not supported".into(),
                    )
                    .into());
                }
                parsed
            }
            None => DEFAULT_LISTEN_ADDR
                .parse::<Multiaddr>()
                .map_err(|err| errors::Network::Listen(err.into()))?,
        },
    };

    let quic_companion = derive_quic_listen_addr(&listen_addr);
    swarm
        .listen_on(listen_addr)
        .map_err(|source| errors::Network::Listen(source.into()))?;
    if let Some(quic_addr) = quic_companion
        && let Err(err) = swarm.listen_on(quic_addr)
    {
        tracing::warn!(%err, "Failed to bind companion QUIC listener");
    }
    Ok(())
}

/// Инициирует стартовое подключение к пиру из `--connect` или `config.network.connect_to`.
fn dial_initial_peer(
    swarm: &mut Swarm<PeerlyBehaviour>,
    cli_connect: Option<Multiaddr>,
    config: &Config,
) -> Result<Option<String>, errors::PeerlyError> {
    if let Some(address) = cli_connect {
        tracing::info!(%address, "Dialing peer from CLI");
        swarm
            .dial(address)
            .map_err(|source| errors::Network::Dial(source.into()))?;
        return Ok(None);
    }

    let Some(raw_addr) = config.network.connect_to.as_deref() else {
        return Ok(None);
    };

    match raw_addr.trim().parse::<Multiaddr>() {
        Ok(address) => {
            tracing::info!(%address, "Dialing peer from config.network.connect_to");
            if let Err(err) = swarm.dial(address) {
                tracing::warn!(%err, "Failed to dial configured connect_to address");
                return Ok(Some(format!("Dial failed: {err}")));
            }
            Ok(None)
        }
        Err(err) => {
            tracing::warn!(%err, address = raw_addr, "Invalid connect_to address in config");
            Ok(Some(format!("Invalid connect_to address: {err}")))
        }
    }
}

/// Запускает выбранный режим интерфейса (`--headless` или GUI) и дожидается остановки ядра.
fn run_interface_and_wait_core(
    runtime: &tokio::runtime::Runtime,
    headless: bool,
    handle: AppHandle,
    app_dir: &Path,
    initial_config: Config,
    core_task: tokio::task::JoinHandle<()>,
) {
    if headless {
        runtime.block_on(async move {
            if let Err(err) = tokio::signal::ctrl_c().await {
                tracing::warn!(%err, "Failed to listen for Ctrl+C");
            } else {
                tracing::info!("Shutdown signal received");
                if let Err(err) = handle.send(AppCommand::Shutdown).await {
                    tracing::warn!(%err, "Failed to send shutdown command");
                }
            }
            if let Err(err) = core_task.await {
                tracing::error!(%err, "Core task terminated unexpectedly");
            }
        });
    } else {
        gui::run(handle.clone(), app_dir, initial_config);
        runtime.block_on(async move {
            if let Err(err) = handle.send(AppCommand::Shutdown).await {
                tracing::debug!(%err, "Core loop already stopped");
            }
            if let Err(err) = core_task.await {
                tracing::error!(%err, "Core task terminated unexpectedly");
            }
        });
    }
}

/// Формирует дополнительный UDP/QUICv1-адрес на том же IP, что и основной TCP-адрес прослушивания.
fn derive_quic_listen_addr(primary: &Multiaddr) -> Option<Multiaddr> {
    if primary.iter().any(|p| matches!(p, Protocol::QuicV1)) {
        return None;
    }
    let ip_proto = primary
        .iter()
        .find(|p| matches!(p, Protocol::Ip4(_) | Protocol::Ip6(_)))?;
    let mut quic = Multiaddr::from(ip_proto);
    quic.push(Protocol::Udp(0));
    quic.push(Protocol::QuicV1);
    Some(quic)
}
