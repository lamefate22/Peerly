//! Вспомогательные RAII-утилиты и фикстуры для модульных и интеграционных тестов.

use std::{io, path::PathBuf};

/// Вычисляет BLAKE3-хэш среза байт для проверок в тестах.
pub fn hash_bytes(data: &[u8]) -> [u8; 32] {
    *blake3::hash(data).as_bytes()
}

/// RAII-обёртка временного файла теста: гарантирует удаление файла и `.peerly_part`.
pub struct TestFile {
    pub path: PathBuf,
}

impl TestFile {
    /// Создаёт уникальный временный путь без записи файла на диск.
    pub fn empty() -> Self {
        let path = std::env::temp_dir().join(format!("peerly-test-{}.bin", uuid::Uuid::new_v4()));
        Self { path }
    }

    /// Создаёт уникальный временный файл и записывает в него указанное содержимое.
    pub fn with_contents(contents: &[u8]) -> io::Result<Self> {
        let file = Self::empty();
        std::fs::write(&file.path, contents)?;
        Ok(file)
    }
}

impl Drop for TestFile {
    fn drop(&mut self) {
        // Уборка выполняется и при падении assertion, если файл успел создаться.
        let _ = std::fs::remove_file(&self.path);
        let _ = std::fs::remove_file(self.path.with_added_extension("peerly_part"));
        let _ = std::fs::remove_file(self.path.with_added_extension("peerly_meta"));
        let _ = std::fs::remove_file(
            self.path
                .with_added_extension("peerly_meta")
                .with_added_extension("tmp"),
        );
    }
}

/// RAII-обёртка временного каталога теста с рекурсивным удалением в `Drop`.
pub struct TestDir {
    pub path: PathBuf,
}

impl TestDir {
    /// Создаёт уникальный пустой каталог во временной директории ОС.
    pub fn new() -> io::Result<Self> {
        let path = std::env::temp_dir().join(format!("peerly-test-dir-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path)?;
        Ok(Self { path })
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
