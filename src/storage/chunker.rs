//! Потоковое блочное чтение, запись `.peerly_part` и атомарная публикация файла.

use crate::errors::{FileSystem, PeerlyError, Storage};
use crate::storage::hasher::compute_file_hash;
use crate::storage::resume::{
    PartialTransferMeta, meta_path_for, remove_partial_meta, save_partial_meta,
};
use std::io::{self, SeekFrom};
#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs::OpenOptions;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex;

/// Размер чанка по умолчанию (256 KiB, степень двойки для быстрого расчёта смещений).
pub const DEFAULT_CHUNK_SIZE: u64 = 256 * 1024;

/// Максимально допустимый размер одного чанка (1 MiB).
pub const MAX_CHUNK_SIZE: u64 = 1024 * 1024;

/// Менеджер блочного чтения, записи во временный `.peerly_part` и финализации файла.
#[derive(Debug, Clone)]
pub struct ChunkFile {
    file_size: u64,
    chunk_size: u64,
    total_chunks: u64,
    path: PathBuf,
    temp_path: PathBuf,
    meta_path: PathBuf,
    source_file: Arc<Mutex<Option<tokio::fs::File>>>,
    temp_file: Arc<Mutex<Option<tokio::fs::File>>>,
}

impl ChunkFile {
    /// Создаёт менеджер чанков с валидацией размера чанка и предвычислением `total_chunks`.
    pub fn new(path: PathBuf, file_size: u64, chunk_size: u64) -> Result<Self, PeerlyError> {
        if chunk_size == 0 || chunk_size > MAX_CHUNK_SIZE || usize::try_from(chunk_size).is_err() {
            return Err(Storage::InvalidChunkSize { chunk_size }.into());
        }

        // Вычисляем количество чанков один раз, чтобы не выполнять деление в циклах.
        let total_chunks = file_size.div_ceil(chunk_size);
        let temp_path = path.with_added_extension("peerly_part");
        let meta_path = meta_path_for(&path);

        Ok(Self {
            file_size,
            chunk_size,
            total_chunks,
            path,
            temp_path,
            meta_path,
            source_file: Arc::new(Mutex::new(None)),
            temp_file: Arc::new(Mutex::new(None)),
        })
    }

    /// Общее количество чанков (для пустого файла — 0).
    #[cfg(test)]
    pub fn total_chunks(&self) -> u64 {
        self.total_chunks
    }

    /// Путь ко временному файлу приёма (`.peerly_part`).
    #[cfg(test)]
    pub fn temp_path(&self) -> &Path {
        &self.temp_path
    }

    /// Верифицирует совпадение данных чанка и ожидаемого BLAKE3-хэша.
    pub fn verify_chunk(data: &[u8], expected_hash: &[u8; 32]) -> bool {
        blake3::hash(data).as_bytes() == expected_hash
    }

    /// Вычисляет смещение и точную ожидаемую длину чанка до обращения к диску.
    pub fn expected_chunk_len(&self, chunk_index: u64) -> Result<usize, PeerlyError> {
        let (_, expected_len) = self.chunk_bounds(chunk_index)?;
        Ok(expected_len)
    }

    fn chunk_bounds(&self, chunk_index: u64) -> Result<(u64, usize), PeerlyError> {
        if chunk_index >= self.total_chunks {
            return Err(Storage::ChunkIndexOutOfBounds {
                index: chunk_index,
                total_chunks: self.total_chunks,
            }
            .into());
        }

        let offset = chunk_index
            .checked_mul(self.chunk_size)
            .ok_or(Storage::OffsetOverflow {
                chunk_index,
                chunk_size: self.chunk_size,
            })?;

        // Индекс строго меньше total_chunks, поэтому offset < self.file_size гарантирован.
        let remaining = self.file_size - offset;
        let expected_len_u64 = remaining.min(self.chunk_size);
        let expected_len =
            usize::try_from(expected_len_u64).map_err(|_| Storage::InvalidChunkSize {
                chunk_size: expected_len_u64,
            })?;

        Ok((offset, expected_len))
    }

    /// Читает нужный чанк из файла в переиспользуемый буфер `buffer`.
    pub async fn read_chunk_into(
        &self,
        chunk_index: u64,
        buffer: &mut Vec<u8>,
    ) -> Result<(), PeerlyError> {
        let (offset, expected_len) = self.chunk_bounds(chunk_index)?;
        let expected_len_u64 =
            u64::try_from(expected_len).map_err(|_| Storage::InvalidChunkSize {
                chunk_size: self.chunk_size,
            })?;

        let mut guard = self.source_file.lock().await;
        let file = match guard.as_mut() {
            Some(file) => file,
            None => {
                let opened =
                    tokio::fs::File::open(&self.path)
                        .await
                        .map_err(|source| FileSystem::Read {
                            path: self.path.clone(),
                            source,
                        })?;
                guard.insert(opened)
            }
        };

        file.seek(SeekFrom::Start(offset))
            .await
            .map_err(|source| FileSystem::Seek {
                path: self.path.clone(),
                source,
            })?;

        buffer.clear();
        buffer.reserve(expected_len);
        // Ограниченное чтение через `take` заполняет только реально прочитанные байты без пред-обнуления.
        file.take(expected_len_u64)
            .read_to_end(buffer)
            .await
            .map_err(|source| FileSystem::Read {
                path: self.path.clone(),
                source,
            })?;

        if buffer.len() < expected_len {
            return Err(Storage::UnexpectedEof {
                path: self.path.clone(),
                chunk_index,
                expected: expected_len,
                actual: buffer.len(),
            }
            .into());
        }

        Ok(())
    }

    /// Читает нужный чанк из файла по индексу, выделяя буфер ровно на ожидаемую длину.
    pub async fn read_chunk(&self, chunk_index: u64) -> Result<Vec<u8>, PeerlyError> {
        let (_, expected_len) = self.chunk_bounds(chunk_index)?;
        let mut buffer = Vec::with_capacity(expected_len);
        self.read_chunk_into(chunk_index, &mut buffer).await?;
        Ok(buffer)
    }

    /// Подготавливает пустой `.peerly_part` до приёма чанков и проверяет, что цель свободна.
    #[cfg(test)]
    pub async fn prepare_temp(&self) -> Result<(), PeerlyError> {
        self.prepare_temp_mode(true).await
    }

    /// Отклоняет существующую символическую ссылку для временного файла `.peerly_part`.
    async fn ensure_temp_not_symlink(&self) -> Result<(), PeerlyError> {
        match tokio::fs::symlink_metadata(&self.temp_path).await {
            Ok(meta) if meta.file_type().is_symlink() => Err(FileSystem::Write {
                path: self.temp_path.clone(),
                source: io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "refusing to follow symlink for .peerly_part",
                ),
            }
            .into()),
            Ok(_) => Ok(()),
            Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(source) => Err(FileSystem::Metadata {
                path: self.temp_path.clone(),
                source,
            }
            .into()),
        }
    }

    /// Подготавливает `.peerly_part`: с нуля (`truncate = true`) либо для докачки (`truncate = false`).
    pub async fn prepare_temp_mode(&self, truncate: bool) -> Result<(), PeerlyError> {
        // symlink_metadata не следует по симлинкам и отлавливает в том числе висячие ссылки.
        match tokio::fs::symlink_metadata(&self.path).await {
            Ok(_) => {
                return Err(Storage::DestinationExists {
                    path: self.path.clone(),
                }
                .into());
            }
            Err(source) if source.kind() == io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(FileSystem::Metadata {
                    path: self.path.clone(),
                    source,
                }
                .into());
            }
        }

        // Создаём недостающие вложенные каталоги (актуально при передаче дерева папок).
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent).await.map_err(|source| {
                FileSystem::CreateDirectory {
                    path: parent.to_path_buf(),
                    source,
                }
            })?;
        }

        // Закрываем возможный предыдущий дескриптор до открытия .peerly_part.
        let mut guard = self.temp_file.lock().await;
        *guard = None;

        if truncate {
            remove_partial_meta(&self.meta_path).await?;
        }
        self.ensure_temp_not_symlink().await?;

        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(truncate)
            .open(&self.temp_path)
            .await
            .map_err(|source| FileSystem::Write {
                path: self.temp_path.clone(),
                source,
            })?;

        file.flush().await.map_err(|source| FileSystem::Write {
            path: self.temp_path.clone(),
            source,
        })?;
        *guard = Some(file);

        Ok(())
    }

    /// Последовательно записывает чанк `0..N` в `.peerly_part`, сбрасывает буфер и обновляет `.peerly_meta`.
    ///
    /// Контракт: вызывается строго последовательно от `chunk_index = 0` до `total_chunks - 1`.
    pub async fn write_chunk_with_meta(
        &self,
        chunk_index: u64,
        data: &[u8],
        file_hash: &[u8; 32],
    ) -> Result<(), PeerlyError> {
        self.write_chunk(chunk_index, data).await?;
        if let Some(file) = self.temp_file.lock().await.as_mut() {
            file.flush().await.map_err(|source| FileSystem::Write {
                path: self.temp_path.clone(),
                source,
            })?;
        }
        let meta = PartialTransferMeta {
            file_size: self.file_size,
            chunk_size: self.chunk_size,
            completed_chunks: chunk_index.saturating_add(1),
            file_hash: *file_hash,
        };
        save_partial_meta(&self.meta_path, &meta).await
    }

    /// Пишет данные чанка по индексу во временный файл с проверкой ожидаемой длины.
    pub async fn write_chunk(&self, chunk_index: u64, data: &[u8]) -> Result<(), PeerlyError> {
        let (offset, expected_len) = self.chunk_bounds(chunk_index)?;
        if data.len() != expected_len {
            return Err(Storage::ChunkSizeMismatch {
                chunk_index,
                expected: expected_len,
                actual: data.len(),
            }
            .into());
        }

        let mut guard = self.temp_file.lock().await;
        let file = match guard.as_mut() {
            Some(file) => file,
            None => {
                self.ensure_temp_not_symlink().await?;
                let opened = OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&self.temp_path)
                    .await
                    .map_err(|source| FileSystem::Write {
                        path: self.temp_path.clone(),
                        source,
                    })?;
                guard.insert(opened)
            }
        };

        file.seek(SeekFrom::Start(offset))
            .await
            .map_err(|source| FileSystem::Seek {
                path: self.temp_path.clone(),
                source,
            })?;

        file.write_all(data)
            .await
            .map_err(|source| FileSystem::Write {
                path: self.temp_path.clone(),
                source,
            })?;

        Ok(())
    }

    /// Проверяет размер и BLAKE3-хэш `.peerly_part`, затем публикует файл без перезаписи цели.
    pub async fn complete_transfer(&self, expected_hash: &[u8; 32]) -> Result<(), PeerlyError> {
        // Сбрасываем буферы и закрываем дескриптор записи перед чтением метаданных, хэшированием и публикацией.
        {
            let mut guard = self.temp_file.lock().await;
            if let Some(mut file) = guard.take() {
                file.flush().await.map_err(|source| FileSystem::Write {
                    path: self.temp_path.clone(),
                    source,
                })?;
            }
        }

        let metadata = tokio::fs::metadata(&self.temp_path)
            .await
            .map_err(|source| FileSystem::Metadata {
                path: self.temp_path.clone(),
                source,
            })?;

        if metadata.len() != self.file_size {
            return Err(Storage::FileSizeMismatch {
                path: self.temp_path.clone(),
                expected: self.file_size,
                actual: metadata.len(),
            }
            .into());
        }

        let hash: [u8; 32] = compute_file_hash(&self.temp_path).await?;
        if &hash != expected_hash {
            return Err(Storage::HashMismatch {
                path: self.path.clone(),
            }
            .into());
        }

        self.publish_without_overwrite().await?;
        // Файл назначения уже атомарно опубликован; ошибка очистки .peerly_meta не должна
        // превращать успешную загрузку в ошибку для вызывающего кода.
        if let Err(err) = remove_partial_meta(&self.meta_path).await {
            tracing::warn!(%err, path = %self.meta_path.display(), "Failed to remove .peerly_meta after publish");
        }
        Ok(())
    }

    /// Сбрасывает буферы и закрывает дескрипторы файлов, сохраняя `.peerly_part` и `.peerly_meta` на диске.
    pub async fn flush_and_release(&self) {
        if let Some(mut file) = self.temp_file.lock().await.take()
            && let Err(err) = file.flush().await
        {
            tracing::warn!(%err, path = %self.temp_path.display(), "Failed to flush .peerly_part on pause/exit");
        }
        *self.source_file.lock().await = None;
    }

    /// Удаляет временные файлы `.peerly_part` и `.peerly_meta`, если они существуют.
    pub async fn discard_temp(&self) -> Result<(), PeerlyError> {
        // На Windows открытый дескриптор препятствует удалению файла; освобождаем его заранее.
        *self.temp_file.lock().await = None;
        *self.source_file.lock().await = None;
        remove_partial_meta(&self.meta_path).await?;
        match tokio::fs::remove_file(&self.temp_path).await {
            Ok(()) => Ok(()),
            Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(source) => Err(FileSystem::Remove {
                path: self.temp_path.clone(),
                source,
            }
            .into()),
        }
    }

    async fn publish_without_overwrite(&self) -> Result<(), PeerlyError> {
        // hard_link атомарно завершается ошибкой AlreadyExists, если целевой путь уже занят.
        match tokio::fs::hard_link(&self.temp_path, &self.path).await {
            Ok(()) => {
                // Основной файл уже опубликован через hard_link; сбой удаления .peerly_part только логируем.
                if let Err(err) = tokio::fs::remove_file(&self.temp_path).await {
                    tracing::warn!(%err, path = %self.temp_path.display(), "Failed to remove .peerly_part after publish");
                }
                Ok(())
            }
            Err(source) if source.kind() == io::ErrorKind::AlreadyExists => {
                Err(Storage::DestinationExists {
                    path: self.path.clone(),
                }
                .into())
            }
            Err(source) => {
                // Фоллбэк для ФС/драйверов без поддержки hard link: `create_new` гарантирует отсутствие перезаписи.
                tracing::debug!(%source, path = %self.path.display(), "hard_link failed; falling back to create_new copy");
                let mut src = tokio::fs::File::open(&self.temp_path)
                    .await
                    .map_err(|err| FileSystem::Read {
                        path: self.temp_path.clone(),
                        source: err,
                    })?;
                let mut dst = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&self.path)
                    .await
                    .map_err(|err| {
                        if err.kind() == io::ErrorKind::AlreadyExists {
                            PeerlyError::from(Storage::DestinationExists {
                                path: self.path.clone(),
                            })
                        } else {
                            PeerlyError::from(FileSystem::Write {
                                path: self.path.clone(),
                                source: err,
                            })
                        }
                    })?;

                if let Err(err) = tokio::io::copy(&mut src, &mut dst).await {
                    drop(dst);
                    let _ = tokio::fs::remove_file(&self.path).await;
                    return Err(FileSystem::Write {
                        path: self.path.clone(),
                        source: err,
                    }
                    .into());
                }
                dst.sync_all().await.map_err(|err| FileSystem::Write {
                    path: self.path.clone(),
                    source: err,
                })?;
                drop(dst);
                drop(src);

                tokio::fs::remove_file(&self.temp_path)
                    .await
                    .map_err(|err| FileSystem::Remove {
                        path: self.temp_path.clone(),
                        source: err,
                    })?;
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{TestFile, hash_bytes};

    /// Проверяет корректность верификации хэша чанка.
    #[test]
    fn ensure_verify_chunk_correctness() {
        let mut buff: Vec<u8> = vec![1, 2, 3];
        let expected_hash = hash_bytes(&buff);

        assert!(ChunkFile::verify_chunk(&buff, &expected_hash));

        buff.push(4);
        assert!(!ChunkFile::verify_chunk(&buff, &expected_hash));
    }

    /// Проверяет валидацию нулевого и слишком большого размера чанка.
    #[test]
    fn rejects_invalid_chunk_sizes() {
        let output = TestFile::empty();

        assert!(matches!(
            ChunkFile::new(output.path.clone(), 100, 0),
            Err(PeerlyError::Storage(Storage::InvalidChunkSize {
                chunk_size: 0
            }))
        ));
        assert!(matches!(
            ChunkFile::new(output.path.clone(), 100, MAX_CHUNK_SIZE + 1),
            Err(PeerlyError::Storage(Storage::InvalidChunkSize { .. }))
        ));
    }

    /// Проверяет обработку пустого файла (0 байт) без запросов чанков.
    #[tokio::test]
    async fn handles_empty_file_transfer() -> Result<(), Box<dyn std::error::Error>> {
        let output = TestFile::empty();
        let empty_hash = hash_bytes(b"");
        let chunker = ChunkFile::new(output.path.clone(), 0, 32)?;

        assert_eq!(chunker.total_chunks(), 0);
        chunker.prepare_temp().await?;
        chunker.complete_transfer(&empty_hash).await?;

        assert_eq!(tokio::fs::read(&output.path).await?, b"");
        assert!(!tokio::fs::try_exists(chunker.temp_path()).await?);
        Ok(())
    }

    /// Проверяет файл меньше одного чанка и повторное чтение.
    #[tokio::test]
    async fn handles_file_smaller_than_chunk() -> Result<(), Box<dyn std::error::Error>> {
        let data = b"hello peerly";
        let expected_hash = hash_bytes(data);
        let output = TestFile::empty();
        let chunker = ChunkFile::new(output.path.clone(), data.len() as u64, 64)?;

        assert_eq!(chunker.total_chunks(), 1);
        assert_eq!(chunker.expected_chunk_len(0)?, data.len());

        chunker.prepare_temp().await?;
        chunker.write_chunk(0, data).await?;
        chunker.complete_transfer(&expected_hash).await?;

        assert_eq!(chunker.read_chunk(0).await?, data);
        Ok(())
    }

    /// Проверяет сборку файла из нескольких чанков с неполным последним чанком и не по порядку.
    #[tokio::test]
    async fn handles_out_of_order_chunks_with_partial_tail()
    -> Result<(), Box<dyn std::error::Error>> {
        let payload: Vec<u8> = (0..75u8).collect();
        let expected_hash = hash_bytes(&payload);
        let output = TestFile::empty();
        let chunker = ChunkFile::new(output.path.clone(), payload.len() as u64, 32)?;

        assert_eq!(chunker.total_chunks(), 3);
        assert_eq!(chunker.expected_chunk_len(2)?, 11);

        chunker.prepare_temp().await?;
        // Пишем чанки в обратном порядке.
        chunker.write_chunk(2, &payload[64..75]).await?;
        chunker.write_chunk(0, &payload[0..32]).await?;
        chunker.write_chunk(1, &payload[32..64]).await?;
        chunker.complete_transfer(&expected_hash).await?;

        // Переиспользуем один буфер при чтении всех чанков.
        let mut reusable = Vec::new();
        let mut assembled = Vec::new();
        for index in 0..chunker.total_chunks() {
            chunker.read_chunk_into(index, &mut reusable).await?;
            assembled.extend_from_slice(&reusable);
        }

        assert_eq!(assembled, payload);
        Ok(())
    }

    /// Проверяет ошибку индекса за пределами файла и неверной длины чанка при записи.
    #[tokio::test]
    async fn rejects_out_of_bounds_index_and_wrong_chunk_len()
    -> Result<(), Box<dyn std::error::Error>> {
        let output = TestFile::empty();
        let chunker = ChunkFile::new(output.path.clone(), 40, 32)?;

        assert!(matches!(
            chunker.read_chunk(2).await,
            Err(PeerlyError::Storage(Storage::ChunkIndexOutOfBounds {
                index: 2,
                total_chunks: 2
            }))
        ));

        chunker.prepare_temp().await?;
        let wrong_write = chunker.write_chunk(1, &[9u8; 10]).await;
        assert!(matches!(
            wrong_write,
            Err(PeerlyError::Storage(Storage::ChunkSizeMismatch {
                chunk_index: 1,
                expected: 8,
                actual: 10
            }))
        ));
        Ok(())
    }

    /// Проверяет ошибку UnexpectedEof при усечении исходного файла.
    #[tokio::test]
    async fn detects_unexpected_eof_on_truncated_source() -> Result<(), Box<dyn std::error::Error>>
    {
        let source = TestFile::with_contents(&[1u8; 20])?;
        let chunker = ChunkFile::new(source.path.clone(), 40, 32)?;

        let result = chunker.read_chunk(0).await;
        assert!(matches!(
            result,
            Err(PeerlyError::Storage(Storage::UnexpectedEof {
                chunk_index: 0,
                expected: 32,
                actual: 20,
                ..
            }))
        ));
        Ok(())
    }

    /// Проверяет отказ при несовпадении хэша и при изменении размера временного файла.
    #[tokio::test]
    async fn rejects_hash_and_size_mismatch_on_complete() -> Result<(), Box<dyn std::error::Error>>
    {
        let output = TestFile::empty();
        let chunker = ChunkFile::new(output.path.clone(), 32, 32)?;

        chunker.prepare_temp().await?;
        let wrong_size = chunker.complete_transfer(&hash_bytes(&[1u8; 32])).await;
        assert!(matches!(
            wrong_size,
            Err(PeerlyError::Storage(Storage::FileSizeMismatch {
                expected: 32,
                actual: 0,
                ..
            }))
        ));

        chunker.write_chunk(0, &[1u8; 32]).await?;
        let wrong_hash = chunker.complete_transfer(&hash_bytes(&[2u8; 32])).await;
        assert!(matches!(
            wrong_hash,
            Err(PeerlyError::Storage(Storage::HashMismatch { .. }))
        ));
        assert!(!tokio::fs::try_exists(&output.path).await?);
        Ok(())
    }

    /// Проверяет запрет молчаливой перезаписи уже существующего файла назначения и очистку `.peerly_part`.
    #[tokio::test]
    async fn refuses_to_overwrite_existing_destination() -> Result<(), Box<dyn std::error::Error>> {
        let existing_bytes = b"existing-do-not-overwrite";
        let output = TestFile::with_contents(existing_bytes)?;
        let new_bytes = b"new-payload-32-bytes-long-value!";
        let chunker = ChunkFile::new(output.path.clone(), new_bytes.len() as u64, 32)?;

        assert!(matches!(
            chunker.prepare_temp().await,
            Err(PeerlyError::Storage(Storage::DestinationExists { .. }))
        ));

        // Имитируем случай, когда файл появился уже после prepare_temp (до финализации).
        chunker.write_chunk(0, new_bytes).await?;
        let publish_result = chunker.complete_transfer(&hash_bytes(new_bytes)).await;
        assert!(matches!(
            publish_result,
            Err(PeerlyError::Storage(Storage::DestinationExists { .. }))
        ));
        assert_eq!(tokio::fs::read(&output.path).await?, existing_bytes);

        chunker.discard_temp().await?;
        assert!(!tokio::fs::try_exists(chunker.temp_path()).await?);
        Ok(())
    }

    /// Проверяет чтение/запись файла ровно из 2 чанков с кэшированным дескриптором.
    #[tokio::test]
    async fn transfers_exact_two_chunks_using_cached_handles()
    -> Result<(), Box<dyn std::error::Error>> {
        let payload: Vec<u8> = (0..64u8).collect();
        let expected_hash = hash_bytes(&payload);
        let output = TestFile::empty();
        let chunker = ChunkFile::new(output.path.clone(), 64, 32)?;

        assert_eq!(chunker.total_chunks(), 2);
        chunker.prepare_temp().await?;
        chunker.write_chunk(0, &payload[..32]).await?;
        chunker.write_chunk(1, &payload[32..]).await?;
        chunker.complete_transfer(&expected_hash).await?;

        assert_eq!(chunker.read_chunk(0).await?, &payload[..32]);
        assert_eq!(chunker.read_chunk(1).await?, &payload[32..]);
        Ok(())
    }
}
