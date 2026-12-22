//! Потоковое вычисление BLAKE3-хэша файла без загрузки его целиком в память.

use crate::errors::{FileSystem, PeerlyError};
use std::io::Read;
use std::path::Path;

/// Потоково вычисляет BLAKE3-хэш файла в отдельной блокирующей задаче без загрузки файла в память.
pub async fn compute_file_hash(path: &Path) -> Result<[u8; 32], PeerlyError> {
    let owned_path = path.to_path_buf();
    tokio::task::spawn_blocking(move || compute_file_hash_blocking(&owned_path))
        .await
        .map_err(|err| {
            PeerlyError::from(FileSystem::Read {
                path: path.to_path_buf(),
                source: std::io::Error::other(err),
            })
        })?
}

fn compute_file_hash_blocking(path: &Path) -> Result<[u8; 32], PeerlyError> {
    let mut buffer: [u8; 65536] = [0u8; 65536];
    compute_file_hash_with_buf(path, &mut buffer)
}

/// Вычисляет BLAKE3-хэш файла в блокирующем контексте с переиспользуемым 64 KiB буфером.
pub(crate) fn compute_file_hash_with_buf(
    path: &Path,
    buffer: &mut [u8; 65536],
) -> Result<[u8; 32], PeerlyError> {
    let mut file = std::fs::File::open(path).map_err(|source| FileSystem::Read {
        path: path.to_path_buf(),
        source,
    })?;

    let mut hasher = blake3::Hasher::new();
    loop {
        let n = file.read(buffer).map_err(|source| FileSystem::Read {
            path: path.to_path_buf(),
            source,
        })?;

        if n == 0 {
            break;
        }

        hasher.update(&buffer[..n]);
    }

    Ok(*hasher.finalize().as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestFile;

    /// Проверяет корректность расчёта хэша пустого файла.
    #[tokio::test]
    async fn calculate_hash_for_empty_file() -> Result<(), Box<dyn std::error::Error>> {
        let file = TestFile::with_contents(b"")?;
        let result = compute_file_hash(&file.path).await?;

        assert_eq!(
            result,
            [
                0xaf, 0x13, 0x49, 0xb9, 0xf5, 0xf9, 0xa1, 0xa6, 0xa0, 0x40, 0x4d, 0xea, 0x36, 0xdc,
                0xc9, 0x49, 0x9b, 0xcb, 0x25, 0xc9, 0xad, 0xc1, 0x12, 0xb7, 0xcc, 0x9a, 0x93, 0xca,
                0xe4, 0x1f, 0x32, 0x62,
            ]
        );
        Ok(())
    }

    /// Проверяет корректность вычисления хэша непустого файла.
    #[tokio::test]
    async fn calculate_hash_for_nonempty_file() -> Result<(), Box<dyn std::error::Error>> {
        let file = TestFile::with_contents(b"abc")?;
        let result = compute_file_hash(&file.path).await?;

        assert_eq!(
            result,
            [
                0x64, 0x37, 0xb3, 0xac, 0x38, 0x46, 0x51, 0x33, 0xff, 0xb6, 0x3b, 0x75, 0x27, 0x3a,
                0x8d, 0xb5, 0x48, 0xc5, 0x58, 0x46, 0x5d, 0x79, 0xdb, 0x03, 0xfd, 0x35, 0x9c, 0x6c,
                0xd5, 0xbd, 0x9d, 0x85,
            ]
        );
        Ok(())
    }

    /// Проверяет многоитерационное хэширование файла крупнее буфера 64 KiB и ошибку отсутствующего файла.
    #[tokio::test]
    async fn hashes_large_file_and_reports_missing_file() -> Result<(), Box<dyn std::error::Error>>
    {
        let data = vec![0x5Au8; 150 * 1024];
        let file = TestFile::with_contents(&data)?;
        let expected = *blake3::hash(&data).as_bytes();
        assert_eq!(compute_file_hash(&file.path).await?, expected);

        let missing = TestFile::empty();
        let err = compute_file_hash(&missing.path).await;
        assert!(matches!(
            err,
            Err(PeerlyError::FileSystem(FileSystem::Read { .. }))
        ));
        Ok(())
    }
}
