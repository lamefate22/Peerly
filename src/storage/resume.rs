//! Метаданные `.peerly_meta` и планирование докачки / пропуска уже проверенных файлов.

use crate::errors::{FileSystem, PeerlyError, Storage};
use crate::storage::hasher::compute_file_hash_with_buf;
use crate::storage::manifest::resolve_destination_path;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tokio::io::AsyncWriteExt;

/// Сериализуемый файл прогресса недокачанного файла (`.peerly_meta`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartialTransferMeta {
    pub file_size: u64,
    pub chunk_size: u64,
    pub completed_chunks: u64,
    pub file_hash: [u8; 32],
}

/// Результат инспекции файла назначения перед запуском или возобновлением загрузки.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileResumeState {
    /// Файл уже существует по целевому пути и полностью совпадает по размеру и BLAKE3.
    SkipVerified,
    /// Найдены совместимые `.peerly_part` и `.peerly_meta`: можно докачать с `completed_chunks`.
    Partial { completed_chunks: u64 },
    /// Загружать заново с нулевого чанка.
    Fresh,
}

/// Возвращает путь к файлу метаданных докачки для указанного файла назначения.
pub fn meta_path_for(dest_path: &Path) -> PathBuf {
    dest_path.with_added_extension("peerly_meta")
}

/// Атомарно сохраняет `.peerly_meta` в TOML-формате (временный файл + `flush` + `rename`).
pub async fn save_partial_meta(
    meta_path: &Path,
    meta: &PartialTransferMeta,
) -> Result<(), PeerlyError> {
    let encoded = toml::to_string(meta).map_err(|err| FileSystem::Write {
        path: meta_path.to_path_buf(),
        source: std::io::Error::other(err),
    })?;
    let temp_path = meta_path.with_added_extension("tmp");
    let mut temp_file = tokio::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temp_path)
        .await
        .map_err(|source| FileSystem::Write {
            path: temp_path.clone(),
            source,
        })?;
    if let Err(source) = temp_file.write_all(encoded.as_bytes()).await {
        drop(temp_file);
        let _ = tokio::fs::remove_file(&temp_path).await;
        return Err(FileSystem::Write {
            path: temp_path,
            source,
        }
        .into());
    }
    if let Err(source) = temp_file.flush().await {
        drop(temp_file);
        let _ = tokio::fs::remove_file(&temp_path).await;
        return Err(FileSystem::Write {
            path: temp_path,
            source,
        }
        .into());
    }
    drop(temp_file);

    if let Err(source) = tokio::fs::rename(&temp_path, meta_path).await {
        let _ = tokio::fs::remove_file(&temp_path).await;
        return Err(FileSystem::Rename {
            path: meta_path.to_path_buf(),
            source,
        }
        .into());
    }
    Ok(())
}

/// Удаляет `.peerly_meta`, если он существует.
pub async fn remove_partial_meta(meta_path: &Path) -> Result<(), PeerlyError> {
    match tokio::fs::remove_file(meta_path).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(FileSystem::Remove {
            path: meta_path.to_path_buf(),
            source,
        }
        .into()),
    }
}

/// Проверяет каталог назначения для всех файлов предложения, вычисляя пропуски и точки докачки.
///
/// Если файл назначения уже существует и его размер или BLAKE3 отличается от ожидаемого,
/// возвращает `Storage::DestinationExists` без молчаливой перезаписи.
pub async fn plan_destination_resume<E>(
    destination_dir: PathBuf,
    entries: E,
    chunk_size: u64,
) -> Result<Vec<FileResumeState>, PeerlyError>
where
    E: AsRef<[(String, u64, [u8; 32])]> + Send + Sync + 'static,
{
    tokio::task::spawn_blocking(move || {
        plan_destination_resume_blocking(&destination_dir, entries.as_ref(), chunk_size)
    })
    .await
    .map_err(|err| {
        PeerlyError::from(FileSystem::Metadata {
            path: PathBuf::new(),
            source: std::io::Error::other(err),
        })
    })?
}

fn plan_destination_resume_blocking(
    destination_dir: &Path,
    entries: &[(String, u64, [u8; 32])],
    chunk_size: u64,
) -> Result<Vec<FileResumeState>, PeerlyError> {
    let mut hash_buf = [0u8; 65536];
    let mut states = Vec::with_capacity(entries.len());

    for (rel_path, expected_size, expected_hash) in entries {
        let target = resolve_destination_path(destination_dir, rel_path)?;
        // symlink_metadata не разыменовывает симлинк на диске (защита от подмены файла ссылкой).
        match std::fs::symlink_metadata(&target) {
            Ok(existing_meta) => {
                if existing_meta.file_type().is_symlink()
                    || !existing_meta.is_file()
                    || existing_meta.len() != *expected_size
                {
                    return Err(Storage::DestinationExists { path: target }.into());
                }
                let actual_hash = compute_file_hash_with_buf(&target, &mut hash_buf)?;
                if actual_hash != *expected_hash {
                    return Err(Storage::DestinationExists { path: target }.into());
                }
                states.push(FileResumeState::SkipVerified);
                continue;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(FileSystem::Metadata {
                    path: target,
                    source,
                }
                .into());
            }
        }

        let part_path = target.with_added_extension("peerly_part");
        let meta_path = meta_path_for(&target);
        let resume_state = inspect_partial_pair_blocking(
            &part_path,
            &meta_path,
            *expected_size,
            chunk_size,
            expected_hash,
        );
        states.push(resume_state);
    }

    Ok(states)
}

fn inspect_partial_pair_blocking(
    part_path: &Path,
    meta_path: &Path,
    expected_size: u64,
    chunk_size: u64,
    expected_hash: &[u8; 32],
) -> FileResumeState {
    if chunk_size == 0 {
        return FileResumeState::Fresh;
    }
    let meta_text = match std::fs::read_to_string(meta_path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return FileResumeState::Fresh,
        Err(err) => {
            tracing::warn!(%err, path = %meta_path.display(), "Failed to read .peerly_meta; restarting file");
            return FileResumeState::Fresh;
        }
    };
    let meta = match toml::from_str::<PartialTransferMeta>(&meta_text) {
        Ok(parsed) => parsed,
        Err(err) => {
            tracing::warn!(%err, path = %meta_path.display(), "Corrupted .peerly_meta; restarting file");
            return FileResumeState::Fresh;
        }
    };
    if meta.file_size != expected_size
        || meta.chunk_size != chunk_size
        || &meta.file_hash != expected_hash
    {
        return FileResumeState::Fresh;
    }

    let total_chunks = expected_size.div_ceil(chunk_size);
    if meta.completed_chunks == 0 || meta.completed_chunks > total_chunks {
        return FileResumeState::Fresh;
    }

    let part_meta = match std::fs::metadata(part_path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return FileResumeState::Fresh,
        Err(err) => {
            tracing::warn!(%err, path = %part_path.display(), "Failed to read .peerly_part metadata; restarting file");
            return FileResumeState::Fresh;
        }
    };
    if !part_meta.is_file() {
        return FileResumeState::Fresh;
    }

    let required_bytes = if meta.completed_chunks == total_chunks {
        expected_size
    } else {
        match meta.completed_chunks.checked_mul(chunk_size) {
            Some(bytes) => bytes,
            None => return FileResumeState::Fresh,
        }
    };
    if part_meta.len() < required_bytes {
        return FileResumeState::Fresh;
    }

    FileResumeState::Partial {
        completed_chunks: meta.completed_chunks,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestDir;

    /// Проверяет пропуск совпавшего файла, конфликт при другом содержимом и план докачки `.peerly_meta`.
    #[tokio::test]
    async fn plans_skip_verified_conflict_and_partial_resume()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let data_done = b"already downloaded content";
        let hash_done = *blake3::hash(data_done).as_bytes();
        let data_partial = b"01234567";
        let hash_partial = *blake3::hash(data_partial).as_bytes();
        let data_fresh = b"fresh";
        let hash_fresh = *blake3::hash(data_fresh).as_bytes();

        // 1. Готовый файл на диске с совпадающим BLAKE3 пропускается.
        std::fs::create_dir_all(dir.path.join("Pack"))?;
        std::fs::write(dir.path.join("Pack").join("done.bin"), data_done)?;

        // 2. Недокачанный файл с `.peerly_part` и `.peerly_meta` планируется к докачке.
        let part_target = dir.path.join("Pack").join("half.bin");
        std::fs::write(part_target.with_added_extension("peerly_part"), b"0123")?;
        save_partial_meta(
            &meta_path_for(&part_target),
            &PartialTransferMeta {
                file_size: data_partial.len() as u64,
                chunk_size: 4,
                completed_chunks: 1,
                file_hash: hash_partial,
            },
        )
        .await?;

        let plan = plan_destination_resume(
            dir.path.clone(),
            vec![
                ("Pack/done.bin".into(), data_done.len() as u64, hash_done),
                (
                    "Pack/half.bin".into(),
                    data_partial.len() as u64,
                    hash_partial,
                ),
                ("Pack/new.bin".into(), data_fresh.len() as u64, hash_fresh),
            ],
            4,
        )
        .await?;

        assert_eq!(
            plan,
            vec![
                FileResumeState::SkipVerified,
                FileResumeState::Partial {
                    completed_chunks: 1
                },
                FileResumeState::Fresh,
            ]
        );

        // 3. Несовпадение хэша уже существующего файла возвращает `DestinationExists`.
        let conflict = plan_destination_resume(
            dir.path.clone(),
            vec![("Pack/done.bin".into(), data_done.len() as u64, [0xEE; 32])],
            4,
        )
        .await;
        assert!(matches!(
            conflict,
            Err(PeerlyError::Storage(Storage::DestinationExists { .. }))
        ));

        // 4. При несовпадении размера чанка в `.peerly_meta` начинается чистая загрузка.
        let other_chunk = plan_destination_resume(
            dir.path.clone(),
            vec![(
                "Pack/half.bin".into(),
                data_partial.len() as u64,
                hash_partial,
            )],
            8,
        )
        .await?;
        assert_eq!(other_chunk, vec![FileResumeState::Fresh]);
        Ok(())
    }

    /// Проверяет все граничные случаи `plan_destination_resume`: конфликты размера/директории,
    /// повреждённую `.peerly_meta`, усечённый `.peerly_part`, 0 чанков/выход за границу и пустой файл.
    #[tokio::test]
    async fn handles_resume_boundary_and_corruption_cases() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = TestDir::new()?;
        let hash_4 = *blake3::hash(b"abcd").as_bytes();
        let hash_empty = *blake3::hash(b"").as_bytes();

        // 1. Совпадение имени, но несовпадение размера -> DestinationExists.
        std::fs::write(dir.path.join("size_diff.bin"), b"12")?;
        let size_conflict = plan_destination_resume(
            dir.path.clone(),
            vec![("size_diff.bin".into(), 4, hash_4)],
            4,
        )
        .await;
        assert!(matches!(
            size_conflict,
            Err(PeerlyError::Storage(Storage::DestinationExists { .. }))
        ));

        // 2. По целевому пути уже существует каталог -> DestinationExists.
        std::fs::create_dir_all(dir.path.join("existing_dir"))?;
        let dir_conflict = plan_destination_resume(
            dir.path.clone(),
            vec![("existing_dir".into(), 4, hash_4)],
            4,
        )
        .await;
        assert!(matches!(
            dir_conflict,
            Err(PeerlyError::Storage(Storage::DestinationExists { .. }))
        ));

        // 3. Повреждённый и пустой `.peerly_meta` -> сброс в Fresh.
        let corrupt_target = dir.path.join("corrupt.bin");
        std::fs::write(corrupt_target.with_added_extension("peerly_part"), b"abcd")?;
        std::fs::write(meta_path_for(&corrupt_target), b"not = [toml")?;
        assert_eq!(
            plan_destination_resume(dir.path.clone(), vec![("corrupt.bin".into(), 8, hash_4)], 4)
                .await?,
            vec![FileResumeState::Fresh]
        );
        std::fs::write(meta_path_for(&corrupt_target), b"")?;
        assert_eq!(
            plan_destination_resume(dir.path.clone(), vec![("corrupt.bin".into(), 8, hash_4)], 4)
                .await?,
            vec![FileResumeState::Fresh]
        );

        // 4. Усечённый `.peerly_part`, `completed_chunks == 0` и `> total_chunks` -> Fresh.
        let trunc_target = dir.path.join("trunc.bin");
        std::fs::write(trunc_target.with_added_extension("peerly_part"), b"ab")?;
        save_partial_meta(
            &meta_path_for(&trunc_target),
            &PartialTransferMeta {
                file_size: 8,
                chunk_size: 4,
                completed_chunks: 1,
                file_hash: hash_4,
            },
        )
        .await?;
        assert_eq!(
            plan_destination_resume(dir.path.clone(), vec![("trunc.bin".into(), 8, hash_4)], 4)
                .await?,
            vec![FileResumeState::Fresh]
        );

        std::fs::write(trunc_target.with_added_extension("peerly_part"), b"abcd")?;
        for invalid_completed in [0u64, 5u64] {
            save_partial_meta(
                &meta_path_for(&trunc_target),
                &PartialTransferMeta {
                    file_size: 8,
                    chunk_size: 4,
                    completed_chunks: invalid_completed,
                    file_hash: hash_4,
                },
            )
            .await?;
            assert_eq!(
                plan_destination_resume(dir.path.clone(), vec![("trunc.bin".into(), 8, hash_4)], 4)
                    .await?,
                vec![FileResumeState::Fresh]
            );
        }

        // 5. Пустой файл (0 байт): отсутствует -> Fresh; уже существует пустым -> SkipVerified.
        assert_eq!(
            plan_destination_resume(
                dir.path.clone(),
                vec![("zero.bin".into(), 0, hash_empty)],
                4
            )
            .await?,
            vec![FileResumeState::Fresh]
        );
        std::fs::write(dir.path.join("zero.bin"), b"")?;
        assert_eq!(
            plan_destination_resume(
                dir.path.clone(),
                vec![("zero.bin".into(), 0, hash_empty)],
                4
            )
            .await?,
            vec![FileResumeState::SkipVerified]
        );

        Ok(())
    }
}
