//! Точка входа сервера-регистратора Peerly Signaling.
#![forbid(unsafe_code)]

use clap::Parser;
use peerly_signaling::{registry::RegistrarConfig, server};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use thiserror::Error;

/// Аргументы запуска сервера-регистратора Peerly.
#[derive(Debug, Parser)]
#[command(
    name = "peerly-signaling",
    version,
    about = "Peerly WebSocket/UDP registrar for direct P2P setup"
)]
struct Args {
    /// Адрес TCP для WebSocket-подключений (за Caddy обычно 127.0.0.1:9000).
    #[arg(long, env = "SIGNALING_WS_LISTEN", default_value = "127.0.0.1:9000")]
    ws_listen: SocketAddr,

    /// Адрес UDP для лёгкого эхо-зонда внешнего порта за NAT.
    #[arg(long, env = "SIGNALING_UDP_LISTEN", default_value = "0.0.0.0:9001")]
    udp_listen: SocketAddr,

    /// Публикуемый клиентам внешний UDP-порт (по умолчанию совпадает с --udp-listen).
    #[arg(long, env = "SIGNALING_UDP_ECHO_PORT")]
    udp_echo_port: Option<u16>,

    /// Путь к TLS-сертификату (PEM), если сервер работает напрямую без Caddy/Nginx.
    #[arg(long, env = "SIGNALING_TLS_CERT", requires = "tls_key")]
    tls_cert: Option<PathBuf>,

    /// Путь к приватному TLS-ключу (PEM), если сервер работает напрямую без Caddy/Nginx.
    #[arg(long, env = "SIGNALING_TLS_KEY", requires = "tls_cert")]
    tls_key: Option<PathBuf>,

    /// TTL регистрации без heartbeat (в секундах).
    #[arg(long, env = "SIGNALING_TTL_SECS", default_value_t = 90)]
    ttl_secs: u64,

    /// Доверять заголовкам X-Forwarded-For / Forwarded при подключении от локального reverse proxy (Caddy/Nginx).
    #[arg(long, env = "SIGNALING_TRUST_PROXY", default_value_t = false)]
    trust_proxy: bool,
}

#[derive(Debug, Error)]
enum AppError {
    #[error("Failed to initialize tokio runtime: {0}.")]
    Runtime(#[from] std::io::Error),
    #[error(transparent)]
    Server(#[from] server::ServerError),
}

fn main() -> Result<(), AppError> {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();

    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    runtime.block_on(async move {
        let cfg = RegistrarConfig {
            ttl: Duration::from_secs(args.ttl_secs.max(15)),
            udp_echo_port: args.udp_echo_port,
            ..Default::default()
        };

        let tls_paths = match (&args.tls_cert, &args.tls_key) {
            (Some(cert), Some(key)) => Some((cert.as_path(), key.as_path())),
            _ => None,
        };

        let running = server::start_server_with_options(
            args.ws_listen,
            args.udp_listen,
            server::ServerOptions {
                tls_paths,
                trust_proxy: args.trust_proxy,
            },
            cfg,
        )
        .await?;
        tracing::info!(
            ws_addr = %running.ws_addr,
            udp_addr = %running.udp_addr,
            tls = tls_paths.is_some(),
            trust_proxy = args.trust_proxy,
            "Peerly signaling registrar started"
        );

        wait_for_shutdown_signal().await;

        running.shutdown().await;
        Ok(())
    })
}

/// Ожидает сигнал остановки (`SIGINT` на всех платформах и `SIGTERM` на Unix).
async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    res = tokio::signal::ctrl_c() => {
                        if let Err(err) = res {
                            tracing::warn!(%err, "Failed to listen for Ctrl+C");
                        } else {
                            tracing::info!("Shutdown signal received (SIGINT)");
                        }
                    }
                    _ = term.recv() => {
                        tracing::info!("Shutdown signal received (SIGTERM)");
                    }
                }
            }
            Err(err) => {
                tracing::warn!(%err, "Failed to install SIGTERM handler; falling back to Ctrl+C");
                if let Err(ctrl_err) = tokio::signal::ctrl_c().await {
                    tracing::warn!(%ctrl_err, "Failed to listen for Ctrl+C");
                } else {
                    tracing::info!("Shutdown signal received (SIGINT)");
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::warn!(%err, "Failed to listen for Ctrl+C");
        } else {
            tracing::info!("Shutdown signal received");
        }
    }
}
