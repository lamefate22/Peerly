//! Валидация безопасных относительных путей, рекурсивный сбор папок и хэширование манифеста.

use crate::errors::{FileSystem, PeerlyError, Storage};
use crate::storage::hasher::compute_file_hash_with_buf;
use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};

/// Максимальная длина относительного пути внутри пакетного предложения.
const MAX_RELATIVE_PATH_LEN: usize = 4096;

/// Максимальное число файлов в одном предложении передачи.
pub const MAX_BATCH_FILES: usize = 16_384;

/// Зарезервированные имена устройств Windows, недопустимые как сегмент пути.
const WINDOWS_RESERVED_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];
/// Символы, запрещённые в именах файлов в Windows/NTFS.
const WINDOWS_FORBIDDEN_CHARS: &[char] = &[':', '*', '?', '"', '<', '>', '|'];

/// Описатель одного подготовленного исходного файла перед отправкой предложения.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedSourceEntry {
    pub file_size: u64,
    pub file_hash: [u8; 32],
    pub source_path: PathBuf,
    pub relative_path: String,
}

/// Подготовленный пакет файлов/папок с суммарным объёмом и общим хэшем манифеста.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedBatch {
    pub total_bytes: u64,
    pub batch_hash: [u8; 32],
    pub root_label: String,
    pub entries: Vec<PreparedSourceEntry>,
}

/// Проверяет одиночное имя файла/каталога: ровно один обычный сегмент без обхода путей.
pub fn validate_file_name(name: &str) -> Result<&str, PeerlyError> {
    if name.is_empty()
        || name.len() > 255
        || name == "."
        || name == ".."
        || name.ends_with(' ')
        || name.ends_with('.')
        || name.contains('/')
        || name.contains('\\')
        || name
            .chars()
            .any(|c| c.is_control() || WINDOWS_FORBIDDEN_CHARS.contains(&c))
    {
        return Err(Storage::InvalidFileName {
            name: name.to_string(),
        }
        .into());
    }

    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(_)), None) => {}
        _ => {
            return Err(Storage::InvalidFileName {
                name: name.to_string(),
            }
            .into());
        }
    }

    // На Windows имена вида `CON.txt`, `CON .txt` или `nul` интерпретируются системой как устройства.
    let stem = name.split('.').next().unwrap_or(name).trim_end();
    if WINDOWS_RESERVED_NAMES
        .iter()
        .any(|reserved| stem.eq_ignore_ascii_case(reserved))
    {
        return Err(Storage::InvalidFileName {
            name: name.to_string(),
        }
        .into());
    }

    Ok(name)
}

/// Проверяет относительный POSIX-путь из сетевого манифеста (`"a/b/file.txt"`).
pub fn validate_relative_path(rel_path: &str) -> Result<&str, PeerlyError> {
    if rel_path.is_empty()
        || rel_path.len() > MAX_RELATIVE_PATH_LEN
        || rel_path.starts_with('/')
        || rel_path.ends_with('/')
        || rel_path.contains('\\')
        || rel_path.chars().any(|c| c.is_control())
    {
        return Err(Storage::InvalidRelativePath {
            path: rel_path.to_string(),
        }
        .into());
    }

    for segment in rel_path.split('/') {
        validate_file_name(segment).map_err(|_| Storage::InvalidRelativePath {
            path: rel_path.to_string(),
        })?;
    }

    Ok(rel_path)
}

/// Безопасно объединяет базовый каталог назначения и проверенный относительный путь.
pub fn resolve_destination_path(
    base_dir: &Path,
    relative_path: &str,
) -> Result<PathBuf, PeerlyError> {
    validate_relative_path(relative_path)?;
    let mut target = base_dir.to_path_buf();
    for segment in relative_path.split('/') {
        target.push(segment);
    }
    Ok(target)
}

/// Вычисляет детерминированный BLAKE3-хэш всего манифеста (или хэш файла для одиночной передачи).
pub fn compute_manifest_hash<'a>(
    entries: impl IntoIterator<Item = (&'a str, u64, &'a [u8; 32])>,
) -> [u8; 32] {
    let mut iter = entries.into_iter();
    let Some(first) = iter.next() else {
        return *blake3::Hasher::new().finalize().as_bytes();
    };
    let Some(second) = iter.next() else {
        return *first.2;
    };
    let mut hasher = blake3::Hasher::new();
    for (rel_path, size, file_hash) in [first, second].into_iter().chain(iter) {
        let len_u64 = u64::try_from(rel_path.len()).unwrap_or(u64::MAX);
        hasher.update(&len_u64.to_le_bytes());
        hasher.update(rel_path.as_bytes());
        hasher.update(&size.to_le_bytes());
        hasher.update(file_hash);
    }
    *hasher.finalize().as_bytes()
}

/// Собирает файлы и вложенные папки из выбранных путей, проверяет пути и вычисляет BLAKE3-хэши.
pub async fn collect_and_hash_sources(paths: Vec<PathBuf>) -> Result<PreparedBatch, PeerlyError> {
    let fallback_path = paths.first().cloned().unwrap_or_default();
    tokio::task::spawn_blocking(move || collect_and_hash_sources_blocking(&paths))
        .await
        .map_err(|err| {
            PeerlyError::from(FileSystem::Read {
                path: fallback_path,
                source: std::io::Error::other(err),
            })
        })?
}

fn collect_and_hash_sources_blocking(paths: &[PathBuf]) -> Result<PreparedBatch, PeerlyError> {
    if paths.is_empty() {
        return Err(Storage::EmptyTransferSelection.into());
    }

    let mut raw_entries: Vec<(PathBuf, String, u64)> = Vec::new();
    let mut seen_rel_paths: HashSet<String> = HashSet::new();
    let mut root_labels: Vec<String> = Vec::with_capacity(paths.len());

    for root in paths {
        let meta = std::fs::symlink_metadata(root).map_err(|source| FileSystem::Metadata {
            path: root.clone(),
            source,
        })?;
        // Игнорируем симлинки на верхнем уровне во избежание выхода за пределы выбранного дерева.
        if meta.file_type().is_symlink() {
            tracing::warn!(path = %root.display(), "Skipping top-level symlink in transfer selection");
            continue;
        }

        let Some(root_name) = root.file_name().and_then(|s| s.to_str()) else {
            return Err(Storage::InvalidFileName {
                name: root.display().to_string(),
            }
            .into());
        };
        validate_file_name(root_name)?;
        if !root_labels.iter().any(|existing| existing == root_name) {
            root_labels.push(root_name.to_string());
        }

        if meta.is_file() {
            push_unique_entry(
                &mut raw_entries,
                &mut seen_rel_paths,
                root.clone(),
                root_name.to_string(),
                meta.len(),
            )?;
        } else if meta.is_dir() {
            walk_dir_recursive(root, root_name, &mut raw_entries, &mut seen_rel_paths)?;
        }
    }

    if raw_entries.is_empty() {
        return Err(Storage::EmptyTransferSelection.into());
    }

    // Детерминированная сортировка гарантирует одинаковый порядок дерева на отправителе и получателе.
    raw_entries.sort_by(|a, b| a.1.cmp(&b.1));

    let mut hash_buf = [0u8; 65536];
    let mut total_bytes: u64 = 0;
    let mut entries = Vec::with_capacity(raw_entries.len());

    for (source_path, relative_path, file_size) in raw_entries {
        let file_hash = compute_file_hash_with_buf(&source_path, &mut hash_buf)?;
        total_bytes = total_bytes
            .checked_add(file_size)
            .ok_or(Storage::TotalSizeOverflow { file_size })?;
        entries.push(PreparedSourceEntry {
            file_size,
            file_hash,
            source_path,
            relative_path,
        });
    }

    let batch_hash = compute_manifest_hash(
        entries
            .iter()
            .map(|e| (e.relative_path.as_str(), e.file_size, &e.file_hash)),
    );
    let root_label = format_batch_root_label(&root_labels, entries.len());

    Ok(PreparedBatch {
        total_bytes,
        batch_hash,
        root_label,
        entries,
    })
}

fn format_batch_root_label(root_labels: &[String], file_count: usize) -> String {
    match root_labels {
        [] => format!("{file_count} files"),
        [single] => single.clone(),
        [first, rest @ ..] => format!("{first} (+{})", rest.len()),
    }
}

fn push_unique_entry(
    raw_entries: &mut Vec<(PathBuf, String, u64)>,
    seen_rel_paths: &mut HashSet<String>,
    source_path: PathBuf,
    relative_path: String,
    file_size: u64,
) -> Result<(), PeerlyError> {
    if raw_entries.len() >= MAX_BATCH_FILES {
        return Err(Storage::TooManyFiles {
            count: raw_entries.len() + 1,
        }
        .into());
    }
    if relative_path.is_empty() || relative_path.len() > MAX_RELATIVE_PATH_LEN {
        return Err(Storage::InvalidRelativePath {
            path: relative_path,
        }
        .into());
    }
    if !seen_rel_paths.insert(relative_path.clone()) {
        return Err(Storage::DuplicateRelativePath {
            path: relative_path,
        }
        .into());
    }
    raw_entries.push((source_path, relative_path, file_size));
    Ok(())
}

fn walk_dir_recursive(
    dir_path: &Path,
    rel_prefix: &str,
    raw_entries: &mut Vec<(PathBuf, String, u64)>,
    seen_rel_paths: &mut HashSet<String>,
) -> Result<(), PeerlyError> {
    let mut dir_entries = Vec::new();
    let read_dir = std::fs::read_dir(dir_path).map_err(|source| FileSystem::Read {
        path: dir_path.to_path_buf(),
        source,
    })?;

    for item in read_dir {
        let entry = item.map_err(|source| FileSystem::Read {
            path: dir_path.to_path_buf(),
            source,
        })?;
        dir_entries.push(entry);
    }

    dir_entries.sort_by_key(|e| e.file_name());

    for entry in dir_entries {
        let path = entry.path();
        let meta = std::fs::symlink_metadata(&path).map_err(|source| FileSystem::Metadata {
            path: path.clone(),
            source,
        })?;
        if meta.file_type().is_symlink() {
            tracing::warn!(path = %path.display(), "Skipping symlink inside directory");
            continue;
        }
        let Some(name_str) = entry.file_name().to_str().map(str::to_owned) else {
            return Err(Storage::InvalidRelativePath {
                path: path.display().to_string(),
            }
            .into());
        };
        let next_rel = format!("{rel_prefix}/{name_str}");
        validate_file_name(&name_str).map_err(|_| Storage::InvalidRelativePath {
            path: next_rel.clone(),
        })?;
        if next_rel.len() > MAX_RELATIVE_PATH_LEN {
            return Err(Storage::InvalidRelativePath { path: next_rel }.into());
        }
        if meta.is_dir() {
            walk_dir_recursive(&path, &next_rel, raw_entries, seen_rel_paths)?;
        } else if meta.is_file() {
            push_unique_entry(raw_entries, seen_rel_paths, path, next_rel, meta.len())?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestDir;

    /// Проверяет валидацию безопасных и опасных относительных путей.
    #[test]
    fn validates_and_rejects_relative_paths() {
        assert!(validate_relative_path("report.pdf").is_ok());
        assert!(validate_relative_path("photos/2026/img_01.png").is_ok());

        for bad in [
            "",
            "/abs/file.txt",
            "trailing/",
            "a//b.txt",
            "a/../b.txt",
            "a\\b.txt",
            "folder/CON.txt",
            "folder/trailing.",
            "bad\0/file.txt",
        ] {
            assert!(
                validate_relative_path(bad).is_err(),
                "expected invalid relative path for {bad:?}"
            );
        }
    }

    /// Проверяет рекурсивный сбор папки с пустыми файлами, дубликаты и отклонённую пустую папку.
    #[tokio::test]
    async fn collects_nested_folder_entries_and_detects_duplicates()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let root_a = dir.path.join("Photos");
        let sub_a = root_a.join("2026");
        std::fs::create_dir_all(&sub_a)?;
        std::fs::write(root_a.join("empty.txt"), b"")?;
        std::fs::write(sub_a.join("pic.jpg"), b"jpeg-bytes")?;

        let batch = collect_and_hash_sources(vec![root_a]).await?;
        assert_eq!(batch.root_label, "Photos");
        assert_eq!(batch.total_bytes, 10);
        assert_eq!(batch.entries.len(), 2);
        assert_eq!(batch.entries[0].relative_path, "Photos/2026/pic.jpg");
        assert_eq!(batch.entries[1].relative_path, "Photos/empty.txt");

        // Пустая папка без файлов отклоняется с `EmptyTransferSelection`.
        let empty_dir = dir.path.join("EmptyFolder");
        std::fs::create_dir_all(&empty_dir)?;
        let empty_res = collect_and_hash_sources(vec![empty_dir]).await;
        assert!(matches!(
            empty_res,
            Err(PeerlyError::Storage(Storage::EmptyTransferSelection))
        ));

        // Два файла с одинаковым именем из разных мест вызывают ошибку дубликата.
        let dup1 = dir.path.join("a").join("same.txt");
        let dup2 = dir.path.join("b").join("same.txt");
        std::fs::create_dir_all(dir.path.join("a"))?;
        std::fs::create_dir_all(dir.path.join("b"))?;
        std::fs::write(&dup1, b"1")?;
        std::fs::write(&dup2, b"2")?;
        let dup_res = collect_and_hash_sources(vec![dup1, dup2]).await;
        assert!(matches!(
            dup_res,
            Err(PeerlyError::Storage(Storage::DuplicateRelativePath { .. }))
        ));

        Ok(())
    }

    /// Проверяет отклонение NTFS ADS (`:`), Windows-имён (`CON`), длины > 255 байт и работу `resolve_destination_path`.
    #[test]
    fn validates_ntfs_forbidden_chars_length_and_destination_resolution()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let ok_path = resolve_destination_path(&dir.path, "sub/2026/report.pdf")?;
        assert_eq!(
            ok_path,
            dir.path.join("sub").join("2026").join("report.pdf")
        );

        let long_seg = "a".repeat(256);
        for bad in [
            "folder/file:ads",
            "folder/bad*name.txt",
            "CON",
            "folder/NUL.txt",
            long_seg.as_str(),
            "../escape.txt",
        ] {
            assert!(
                resolve_destination_path(&dir.path, bad).is_err(),
                "expected invalid relative path {bad:?}"
            );
        }
        Ok(())
    }

    /// Проверяет детерминированность `compute_manifest_hash` (включая одиночный проброс и пустой список).
    #[test]
    fn computes_deterministic_manifest_hashes() {
        let single_hash = [0x42u8; 32];
        assert_eq!(
            compute_manifest_hash([("a.bin", 10u64, &single_hash)]),
            single_hash
        );

        let h1 = *blake3::hash(b"one").as_bytes();
        let h2 = *blake3::hash(b"two").as_bytes();
        let batch_ab = compute_manifest_hash([("a.txt", 3u64, &h1), ("b.txt", 3u64, &h2)]);
        let batch_ab_repeat = compute_manifest_hash([("a.txt", 3u64, &h1), ("b.txt", 3u64, &h2)]);
        let batch_ba = compute_manifest_hash([("b.txt", 3u64, &h2), ("a.txt", 3u64, &h1)]);
        assert_eq!(batch_ab, batch_ab_repeat);
        assert_ne!(batch_ab, batch_ba);
        assert_ne!(
            compute_manifest_hash(std::iter::empty::<(&str, u64, &[u8; 32])>()),
            [0u8; 32]
        );
    }

    /// Проверяет пропуск симлинка внутри папки (если ОС разрешает создание симлинка).
    #[tokio::test]
    async fn skips_symlinks_inside_directory_when_supported()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let pack = dir.path.join("Pack");
        std::fs::create_dir_all(&pack)?;
        let real_file = pack.join("real.txt");
        let outside = dir.path.join("secret.txt");
        std::fs::write(&real_file, b"ok")?;
        std::fs::write(&outside, b"secret")?;
        let link_path = pack.join("link.txt");

        #[cfg(unix)]
        let link_res = std::os::unix::fs::symlink(&outside, &link_path);
        #[cfg(windows)]
        let link_res = std::os::windows::fs::symlink_file(&outside, &link_path);

        if link_res.is_ok() {
            let batch = collect_and_hash_sources(vec![pack]).await?;
            assert_eq!(batch.entries.len(), 1);
            assert_eq!(batch.entries[0].relative_path, "Pack/real.txt");
        }
        Ok(())
    }

    /// Проверяет отклонение зарезервированного имени Windows с завершающими пробелами перед точкой (`CON .txt`).
    #[test]
    fn rejects_windows_reserved_name_with_trailing_space() {
        assert!(validate_file_name("CON .txt").is_err());
        assert!(validate_file_name("nul .log").is_err());
    }
}
