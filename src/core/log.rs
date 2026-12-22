//! Инициализация структурированного логирования `tracing` с ежедневной ротацией файлов.

use crate::errors::{Log, PeerlyError};
use std::path::Path;
use tracing_appender::non_blocking::{NonBlockingBuilder, WorkerGuard};
use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::{
    filter::{LevelFilter, Targets},
    fmt,
    prelude::*,
};

/// Возвращает фильтр логирования по умолчанию (`WARN` для зависимостей, `INFO` для крейтов Peerly).
fn default_log_targets() -> Targets {
    Targets::new()
        .with_default(LevelFilter::WARN)
        .with_target("Peerly", LevelFilter::INFO)
        .with_target("peerly", LevelFilter::INFO)
        .with_target("peerly_signaling", LevelFilter::INFO)
        .with_target("signaling_proto", LevelFilter::INFO)
}

/// Разбирает значение `RUST_LOG` в `Targets` с возвратом необязательного текста предупреждения.
pub(crate) fn parse_log_filter(
    raw: Result<String, std::env::VarError>,
) -> (Targets, Option<String>) {
    match raw {
        Ok(value) if value.trim().is_empty() => (default_log_targets(), None),
        Ok(value) => match value.parse::<Targets>() {
            Ok(parsed) => (parsed, None),
            Err(err) => (
                default_log_targets(),
                Some(format!(
                    "Invalid RUST_LOG value {value:?} ({err}); using default filter"
                )),
            ),
        },
        Err(std::env::VarError::NotPresent) => (default_log_targets(), None),
        Err(std::env::VarError::NotUnicode(_)) => (
            default_log_targets(),
            Some("RUST_LOG contains invalid UTF-8; using default filter".into()),
        ),
    }
}

/// Инициализирует логирование в ротируемые файлы в каталоге `dir` и (при `enable_stderr`) в `stderr`.
/// Сторонние зависимости (включая `gpui_platform_windows`) ограничены `WARN`, наши крейты — `INFO`
/// (переопределяется переменной `RUST_LOG`).
pub fn initialize_logger(
    dir: &Path,
    enable_stderr: bool,
    stderr_is_terminal: bool,
) -> Result<WorkerGuard, PeerlyError> {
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

    let (filter, rust_log_warning) = parse_log_filter(std::env::var("RUST_LOG"));

    let (non_blocking, guard) = NonBlockingBuilder::default().finish(appender);
    let stderr_layer = enable_stderr.then(|| {
        fmt::layer()
            .compact()
            .with_target(false)
            .with_ansi(stderr_is_terminal)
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
        tracing::warn!("{warning}");
    }

    Ok(guard)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestFile;

    /// Проверяет разбор валидного, пустого, отсутствующего и некорректного `RUST_LOG` без мутации окружения.
    #[test]
    fn parses_rust_log_filter_variants() {
        let (_, warn_missing) = parse_log_filter(Err(std::env::VarError::NotPresent));
        assert!(warn_missing.is_none());

        let (_, warn_empty) = parse_log_filter(Ok("   ".into()));
        assert!(warn_empty.is_none());

        let (_, warn_valid) = parse_log_filter(Ok("Peerly=debug,warn".into()));
        assert!(warn_valid.is_none());

        let (_, warn_invalid) = parse_log_filter(Ok("=invalid=".into()));
        assert!(warn_invalid.is_some());

        let (_, warn_non_utf8) = parse_log_filter(Err(std::env::VarError::NotUnicode(
            std::ffi::OsString::new(),
        )));
        assert!(warn_non_utf8.is_some());
    }

    /// Проверяет возврат типизированной ошибки при невозможности создать лог-файл по пути обычного файла.
    #[test]
    fn returns_typed_error_when_log_dir_is_a_file() -> Result<(), Box<dyn std::error::Error>> {
        let blocking_file = TestFile::with_contents(b"not a directory")?;
        let res = initialize_logger(&blocking_file.path, false, false);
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
        let guard = initialize_logger(&dir.path, false, false)?;
        let second = initialize_logger(&dir.path, true, false);
        assert!(matches!(
            second,
            Err(PeerlyError::Log(Log::InitSubscriber(_)))
        ));
        drop(guard);
        Ok(())
    }
}
