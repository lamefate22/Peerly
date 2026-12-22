//! Общие утилиты чтения, проверки размера и безопасного копирования TOML-ресурсов UI.

use crate::errors::PeerlyError;
use std::fs;
use std::path::{Path, PathBuf};

/// Ожидаемая версия вшитых и пользовательских файлов тем и локализации.
pub const APP_ASSET_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Максимальный допустимый размер пользовательского TOML-файла темы или локали (1 МиБ).
pub const MAX_ASSET_TOML_BYTES: u64 = 1024 * 1024;

/// Проверяет размер файла до чтения в память и загружает содержимое TOML-ресурса в строку.
pub(crate) fn read_toml_with_size_limit(
    path: &Path,
    map_err: impl Fn(PathBuf, String) -> PeerlyError,
) -> Result<String, PeerlyError> {
    let meta =
        fs::metadata(path).map_err(|source| map_err(path.to_path_buf(), source.to_string()))?;
    if !meta.is_file() {
        return Err(map_err(
            path.to_path_buf(),
            "resource path is not a regular file".into(),
        ));
    }
    if meta.len() > MAX_ASSET_TOML_BYTES {
        return Err(map_err(
            path.to_path_buf(),
            format!(
                "file size {} bytes exceeds limit of {MAX_ASSET_TOML_BYTES} bytes",
                meta.len()
            ),
        ));
    }
    fs::read_to_string(path).map_err(|source| map_err(path.to_path_buf(), source.to_string()))
}

/// Подбирает безопасное имя файла для сохранения пользовательского `.toml` внутри папки приложения.
pub(crate) fn sanitize_custom_toml_filename(
    source_path: &Path,
    reserved_names: &[&str],
    fallback_stem: &str,
) -> String {
    let raw_stem = source_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(fallback_stem);
    let sanitized: String = raw_stem
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let stem = if sanitized.trim_matches('_').is_empty() {
        fallback_stem.to_string()
    } else {
        sanitized
    };
    let candidate = format!("{stem}.toml");
    if reserved_names
        .iter()
        .any(|reserved| reserved.eq_ignore_ascii_case(&candidate))
    {
        format!("custom-{candidate}")
    } else {
        candidate
    }
}

/// Копирует проверенный `.toml`-ресурс в каталог приложения без перезаписи чужих файлов (без TOCTOU).
pub(crate) fn install_custom_asset_file(
    raw_toml: &str,
    file_name: &str,
    target_dir: &Path,
    map_err: impl Fn(PathBuf, String) -> PeerlyError,
) -> Result<PathBuf, PeerlyError> {
    use std::io::Write;
    fs::create_dir_all(target_dir)
        .map_err(|source| map_err(target_dir.to_path_buf(), source.to_string()))?;

    let stem = file_name.strip_suffix(".toml").unwrap_or(file_name);
    for idx in 0..10_000usize {
        let candidate_name = if idx == 0 {
            file_name.to_string()
        } else {
            format!("{stem}-{idx}.toml")
        };
        let dest_path = target_dir.join(candidate_name);
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&dest_path)
        {
            Ok(mut file) => {
                file.write_all(raw_toml.as_bytes())
                    .map_err(|source| map_err(dest_path.clone(), source.to_string()))?;
                return Ok(dest_path);
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(source) => return Err(map_err(dest_path, source.to_string())),
        }
    }
    let dest_path = target_dir.join(format!("{stem}-{}.toml", uuid::Uuid::new_v4()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&dest_path)
        .map_err(|source| map_err(dest_path.clone(), source.to_string()))?;
    file.write_all(raw_toml.as_bytes())
        .map_err(|source| map_err(dest_path.clone(), source.to_string()))?;
    Ok(dest_path)
}

/// Сканирует каталог пользовательских `.toml`-файлов, фиксируя ошибки чтения в `warnings`.
pub(crate) fn read_custom_toml_files(
    dir: &Path,
    warnings: &mut Vec<String>,
    kind_label: &str,
) -> Vec<PathBuf> {
    if !dir.exists() {
        return Vec::new();
    }
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) => {
            tracing::warn!(%err, path = %dir.display(), "Failed to read custom directory");
            warnings.push(format!("{kind_label}: {err}"));
            return Vec::new();
        }
    };

    let mut paths = Vec::new();
    for entry_res in entries {
        match entry_res {
            Ok(entry) => {
                let path = entry.path();
                if path.extension().and_then(|ext| ext.to_str()) == Some("toml") {
                    paths.push(path);
                }
            }
            Err(err) => {
                tracing::warn!(%err, path = %dir.display(), "Failed to read directory entry");
                warnings.push(format!("{kind_label}: {err}"));
            }
        }
    }
    paths.sort();
    paths
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::App;
    use crate::test_utils::TestDir;

    /// Проверяет санитизацию имён импортируемых TOML-ресурсов и защиту встроенных имён.
    #[test]
    fn sanitizes_custom_toml_filenames_and_reserves_builtins() {
        assert_eq!(
            sanitize_custom_toml_filename(
                Path::new("my theme (v2)!.toml"),
                &["dark.toml", "light.toml"],
                "custom-theme",
            ),
            "my_theme__v2__.toml"
        );
        assert_eq!(
            sanitize_custom_toml_filename(
                Path::new("dark.toml"),
                &["dark.toml", "light.toml"],
                "custom-theme",
            ),
            "custom-dark.toml"
        );
        assert_eq!(
            sanitize_custom_toml_filename(
                Path::new("@@@.toml"),
                &["ru.toml", "en.toml"],
                "custom-locale",
            ),
            "custom-locale.toml"
        );
    }

    /// Проверяет отклонение слишком крупных и нефайловых путей до чтения TOML в память.
    #[test]
    fn rejects_oversized_and_non_file_toml_assets() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let map_err = |p, r| PeerlyError::App(App::InvalidTheme { path: p, reason: r });

        let ok_file = dir.path.join("small.toml");
        fs::write(&ok_file, "name = \"Small\"\n")?;
        assert!(read_toml_with_size_limit(&ok_file, map_err).is_ok());

        let big_file = dir.path.join("too_big.toml");
        let file = fs::File::create(&big_file)?;
        file.set_len(MAX_ASSET_TOML_BYTES + 1)?;
        assert!(matches!(
            read_toml_with_size_limit(&big_file, map_err),
            Err(PeerlyError::App(App::InvalidTheme { .. }))
        ));

        let subdir = dir.path.join("folder.toml");
        fs::create_dir_all(&subdir)?;
        assert!(matches!(
            read_toml_with_size_limit(&subdir, map_err),
            Err(PeerlyError::App(App::InvalidTheme { .. }))
        ));
        Ok(())
    }
}
