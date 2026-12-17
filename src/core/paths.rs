//! Разрешение рабочих каталогов узла и приоритета пути к файлу конфигурации.

use crate::core::toml::config::FSMode;
use crate::errors::{App, FileSystem, PeerlyError};
use std::{
    env,
    ffi::OsStr,
    fs,
    path::{Path, PathBuf},
};

/// Рабочие каталоги конкретного экземпляра Peerly (`identity.key`, логи, профили).
pub struct AppPaths {
    pub app_dir: PathBuf,
    pub app_logs_dir: PathBuf,
}

impl AppPaths {
    /// Возвращает системный каталог Peerly по умолчанию (без создания директорий).
    pub fn default_system_dir() -> Result<PathBuf, PeerlyError> {
        let system_config_directory = match dirs::config_dir() {
            Some(dir) => dir,
            None => env::current_dir().map_err(|source| App::NoConfigDir { source })?,
        };

        Ok(system_config_directory.join("Peerly"))
    }

    /// Разрешает путь к `config.toml` ДО чтения настроек: `--config` -> `PEERLY_CONFIG` -> `<data_dir>/config.toml` -> системный.
    pub fn resolve_config_path(
        cli_config: Option<&Path>,
        env_config: Option<&OsStr>,
        data_dir: Option<&Path>,
    ) -> Result<PathBuf, PeerlyError> {
        if let Some(path) = cli_config {
            return Ok(path.to_path_buf());
        }
        if let Some(raw_env) = env_config.filter(|value| !value.is_empty()) {
            return Ok(PathBuf::from(raw_env));
        }
        if let Some(dir) = data_dir {
            return Ok(dir.join("config.toml"));
        }

        Ok(Self::default_system_dir()?.join("config.toml"))
    }

    /// Открывает и подготавливает рабочие каталоги по режиму хранения из конфигурации.
    pub fn from_mode(mode: FSMode) -> Result<Self, PeerlyError> {
        let app_dir = match mode {
            FSMode::System => Self::default_system_dir()?,
            FSMode::Current => env::current_dir()
                .map_err(|source| App::NoConfigDir { source })?
                .join("Peerly"),
        };

        Self::from_dir(app_dir)
    }

    /// Использует указанный каталог как корень конкретного узла.
    pub fn from_dir(app_dir: PathBuf) -> Result<Self, PeerlyError> {
        let app_logs_dir = app_dir.join("logs");
        fs::create_dir_all(&app_logs_dir).map_err(|source| FileSystem::CreateDirectory {
            path: app_logs_dir.clone(),
            source,
        })?;

        Ok(Self {
            app_dir,
            app_logs_dir,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    /// Проверяет приоритет разрешения пути конфига: `--config` > `PEERLY_CONFIG` > `--data-dir` > system.
    #[test]
    fn resolves_config_path_by_priority() -> Result<(), Box<dyn std::error::Error>> {
        let cli = PathBuf::from("cli/custom.toml");
        let env_val = OsString::from("env/peerly.toml");
        let data_dir = PathBuf::from("node-a");

        assert_eq!(
            AppPaths::resolve_config_path(Some(&cli), Some(&env_val), Some(&data_dir))?,
            cli
        );
        assert_eq!(
            AppPaths::resolve_config_path(None, Some(&env_val), Some(&data_dir))?,
            PathBuf::from("env/peerly.toml")
        );
        // Пустая переменная окружения игнорируется.
        assert_eq!(
            AppPaths::resolve_config_path(None, Some(OsStr::new("")), Some(&data_dir))?,
            data_dir.join("config.toml")
        );
        assert_eq!(
            AppPaths::resolve_config_path(None, None, None)?,
            AppPaths::default_system_dir()?.join("config.toml")
        );
        Ok(())
    }

    /// Проверяет создание подкаталога `logs` при инициализации `AppPaths::from_dir`.
    #[test]
    fn creates_logs_subdir_via_from_dir() -> Result<(), Box<dyn std::error::Error>> {
        let dir = crate::test_utils::TestDir::new()?;
        let paths = AppPaths::from_dir(dir.path.clone())?;
        assert_eq!(paths.app_dir, dir.path);
        assert_eq!(paths.app_logs_dir, dir.path.join("logs"));
        assert!(paths.app_logs_dir.is_dir());
        Ok(())
    }
}
