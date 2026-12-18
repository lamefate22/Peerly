//! Инициализация структурированного логирования `tracing` с ежедневной ротацией файлов.

use crate::errors::{Log, PeerlyError};
use std::{io::IsTerminal, path::Path};
use tracing_appender::non_blocking::{NonBlockingBuilder, WorkerGuard};
use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::{
    filter::{LevelFilter, Targets},
    fmt,
    prelude::*,
};

/// Инициализирует логирование в ротируемые файлы в каталоге `dir` и (при `enable_stderr`) в `stderr`.
/// Сторонние зависимости (включая `gpui_platform_windows`) ограничены `WARN`, наши крейты — `INFO`
/// (переопределяется переменной `RUST_LOG`).
pub fn initialize_logger(dir: &Path, enable_stderr: bool) -> Result<WorkerGuard, PeerlyError> {
    let appender = RollingFileAppender::builder()
        .rotation(Rotation::DAILY)
        .filename_prefix("peerly")
        .filename_suffix("log")
        .max_log_files(3)
        .build(dir)
        .map_err(|source| Log::CreateAppender {
            path: dir.to_path_buf(),
            source,
        })?;

    let default_targets = Targets::new()
        .with_default(LevelFilter::WARN)
        .with_target("Peerly", LevelFilter::INFO)
        .with_target("peerly", LevelFilter::INFO)
        .with_target("peerly_signaling", LevelFilter::INFO)
        .with_target("signaling_proto", LevelFilter::INFO);
    let mut rust_log_warning: Option<String> = None;
    let filter = match std::env::var("RUST_LOG") {
        Ok(raw) => match raw.parse::<Targets>() {
            Ok(parsed) => parsed,
            Err(err) => {
                rust_log_warning = Some(format!(
                    "Invalid RUST_LOG value {raw:?} ({err}); using default filter"
                ));
                default_targets
            }
        },
        Err(std::env::VarError::NotPresent) => default_targets,
        Err(std::env::VarError::NotUnicode(_)) => {
            rust_log_warning = Some("RUST_LOG contains invalid UTF-8; using default filter".into());
            default_targets
        }
    };

    let (non_blocking, guard) = NonBlockingBuilder::default().finish(appender);
    let stderr_layer = enable_stderr.then(|| {
        fmt::layer()
            .compact()
            .with_target(false)
            .with_ansi(std::io::stderr().is_terminal())
            .with_writer(std::io::stderr)
    });
    tracing_subscriber::registry()
        .with(filter)
        .with(stderr_layer)
        .with(
            fmt::layer()
                .with_writer(non_blocking)
                .with_ansi(false)
                .with_target(true),
        )
        .try_init()
        .map_err(Log::from)?;

    if let Some(warning) = rust_log_warning {
        if enable_stderr {
            eprintln!("Warning: {warning}");
        }
        tracing::warn!("{warning}");
    }

    Ok(guard)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestFile;

    /// Проверяет возврат типизированной ошибки при невозможности создать лог-файл по пути обычного файла.
    #[test]
    fn returns_typed_error_when_log_dir_is_a_file() -> Result<(), Box<dyn std::error::Error>> {
        let blocking_file = TestFile::with_contents(b"not a directory")?;
        let res = initialize_logger(&blocking_file.path, false);
        assert!(matches!(
            res,
            Err(PeerlyError::Log(Log::CreateAppender { .. }))
        ));
        Ok(())
    }

    /// Проверяет успешную инициализацию файлового логгера (без `stderr`) и ошибку `InitSubscriber` при повторном вызове.
    #[test]
    fn initializes_logger_and_rejects_second_subscriber() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = crate::test_utils::TestDir::new()?;
        let guard = initialize_logger(&dir.path, false)?;
        let second = initialize_logger(&dir.path, true);
        assert!(matches!(
            second,
            Err(PeerlyError::Log(Log::InitSubscriber(_)))
        ));
        drop(guard);
        Ok(())
    }
}
