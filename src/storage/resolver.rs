//! Кроссплатформенный модуль нормализации путей

/// Функция нормализации путей для Windows
#[cfg(target_os = "windows")]
pub fn normalize_path(path: &str) -> String {
    path.replace("/", "\\")
}

/// Функция нормализации путей для Linux/MacOS
#[cfg(not(target_os = "windows"))]
pub fn normalize_path(path: &str) -> String {
    path.replace("\\", "/")
}

/// Простые тесты нормализации путей под все платформы
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(target_os = "windows")]
    fn test_windows_normalize() {
        let incorrect = "C:/Users/Test";
        let correct = normalize_path(incorrect);

        assert_eq!(correct, "C:\\Users\\Test");
    }

    #[test]
    #[cfg(not(target_os = "windows"))]
    fn test_linux_normalize() {
        let incorrect = "\\home\\test";
        let correct = normalize_path(incorrect);

        assert_eq!(correct, "/home/test");
    }
}
