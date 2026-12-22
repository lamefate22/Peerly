//! Журнал завершённых и отменённых передач с атомарным сохранением в `history.toml`.

use crate::app::handle::TransferDirection;
use crate::core::toml::config::{ConfigError, save_toml_atomic};
use serde::{Deserialize, Serialize};
use std::io;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::fs;
use uuid::Uuid;

/// Имя файла журнала передач внутри рабочего каталога приложения.
pub const HISTORY_FILE_NAME: &str = "history.toml";

/// Итоговый статус завершённой передачи для журнала.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferHistoryOutcome {
    Completed,
    Cancelled,
    Failed,
}

/// Запись истории одной передачи файла.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TransferHistoryEntry {
    pub timestamp_unix_secs: u64,
    pub total_bytes: u64,
    #[serde(default)]
    pub transferred_bytes: u64,
    #[serde(default)]
    pub duration_ms: u64,
    pub transfer_id: Uuid,
    pub peer_id: String,
    pub file_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_reason: Option<String>,
    pub outcome: TransferHistoryOutcome,
    pub direction: TransferDirection,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
struct HistoryDocument {
    entries: Vec<TransferHistoryEntry>,
}

/// Возвращает текущее время в секундах от эпохи Unix (или `0` при сбое системных часов).
pub fn current_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

/// Форматирует Unix-метку в читаемую дату-время UTC (`DD.MM.YYYY HH:MM`).
pub fn format_utc_timestamp(unix_secs: u64) -> String {
    let secs_of_day = unix_secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;

    // Алгоритм Ховарда Хиннанта: перевод дней от 1970-01-01 в григорианский календарь.
    let days = i64::try_from(unix_secs / 86_400)
        .unwrap_or(i64::MAX - 719_468)
        .saturating_add(719_468);
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let doe = u64::try_from(days - era * 146_097).unwrap_or(0);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = i64::try_from(yoe).unwrap_or(0) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);

    format!("{day:02}.{month:02}.{year:04} {hour:02}:{minute:02} UTC")
}

/// Обрезает журнал передач до заданного лимита (`0` отключает авто-очистку).
/// Возвращает `true`, если старые записи были удалены.
pub fn trim_history_entries(entries: &mut Vec<TransferHistoryEntry>, limit: usize) -> bool {
    if limit > 0 && entries.len() > limit {
        entries.truncate(limit);
        true
    } else {
        false
    }
}

/// Добавляет новую запись в начало журнала, не допуская дубликатов `transfer_id` и превышения `limit`.
pub fn push_history_entry(
    entries: &mut Vec<TransferHistoryEntry>,
    entry: TransferHistoryEntry,
    limit: usize,
) {
    if entries
        .iter()
        .any(|existing| existing.transfer_id == entry.transfer_id)
    {
        return;
    }
    entries.insert(0, entry);
    trim_history_entries(entries, limit);
}

/// Загружает журнал передач из TOML-файла с учётом лимита (при отсутствии файла возвращает пустой список).
pub async fn load_history(
    path: &Path,
    limit: usize,
) -> Result<Vec<TransferHistoryEntry>, ConfigError> {
    let contents = match fs::read_to_string(path).await {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(ConfigError::Read {
                path: path.to_path_buf(),
                source,
            });
        }
    };

    let mut doc: HistoryDocument =
        toml::from_str(&contents).map_err(|source| ConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
    trim_history_entries(&mut doc.entries, limit);
    Ok(doc.entries)
}

#[derive(Serialize)]
struct HistoryDocumentRef<'a> {
    entries: &'a [TransferHistoryEntry],
}

/// Атомарно сохраняет журнал передач в TOML-файл с учётом настроенного лимита.
pub async fn save_history(
    path: &Path,
    entries: &[TransferHistoryEntry],
    limit: usize,
) -> Result<(), ConfigError> {
    let capped = if limit > 0 && entries.len() > limit {
        &entries[..limit]
    } else {
        entries
    };
    let doc = HistoryDocumentRef { entries: capped };
    save_toml_atomic(path, &doc).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::toml::config::DEFAULT_HISTORY_LIMIT;
    use crate::test_utils::TestDir;

    fn sample_entry(idx: usize) -> TransferHistoryEntry {
        let total = 1024 * (idx as u64 + 1);
        TransferHistoryEntry {
            timestamp_unix_secs: 1_765_972_800 + idx as u64,
            total_bytes: total,
            transferred_bytes: total,
            duration_ms: 500 + idx as u64 * 10,
            transfer_id: Uuid::new_v4(),
            peer_id: "12D3KooWQ4hvpu58c3LV1WayGNMdxHQSM4WXvd9HTqMsfw9pJ3UH".into(),
            file_name: format!("file-{idx}.bin"),
            error_reason: None,
            outcome: TransferHistoryOutcome::Completed,
            direction: TransferDirection::Outgoing,
        }
    }

    /// Проверяет сохранение и загрузку журнала, дедупликацию и ограничение размера.
    #[tokio::test]
    async fn saves_loads_and_caps_transfer_history() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let history_path = dir.path.join(HISTORY_FILE_NAME);

        assert!(
            load_history(&history_path, DEFAULT_HISTORY_LIMIT)
                .await?
                .is_empty()
        );

        let mut entries = Vec::new();
        for idx in 0..(DEFAULT_HISTORY_LIMIT + 5) {
            push_history_entry(&mut entries, sample_entry(idx), DEFAULT_HISTORY_LIMIT);
        }
        assert_eq!(entries.len(), DEFAULT_HISTORY_LIMIT);

        let dup = entries[0].clone();
        push_history_entry(&mut entries, dup, DEFAULT_HISTORY_LIMIT);
        assert_eq!(entries.len(), DEFAULT_HISTORY_LIMIT);

        save_history(&history_path, &entries, DEFAULT_HISTORY_LIMIT).await?;
        let loaded = load_history(&history_path, DEFAULT_HISTORY_LIMIT).await?;
        assert_eq!(loaded, entries);

        // Нулевой лимит отключает авто-очистку и не обрезает журнал.
        let mut unlimited = Vec::new();
        for idx in 0..(DEFAULT_HISTORY_LIMIT + 2) {
            push_history_entry(&mut unlimited, sample_entry(idx), 0);
        }
        assert_eq!(unlimited.len(), DEFAULT_HISTORY_LIMIT + 2);
        assert!(!trim_history_entries(&mut unlimited, 0));
        assert!(trim_history_entries(&mut unlimited, 5));
        assert_eq!(unlimited.len(), 5);
        Ok(())
    }

    /// Проверяет преобразование Unix-метки времени в дату и время UTC.
    #[test]
    fn formats_utc_timestamp_deterministically() {
        assert_eq!(format_utc_timestamp(0), "01.01.1970 00:00 UTC");
        assert_eq!(format_utc_timestamp(1_765_972_800), "17.12.2025 12:00 UTC");
    }

    /// Проверяет обратную совместимость загрузки старого `history.toml` без длительности и переданных байт.
    #[test]
    fn deserializes_legacy_history_without_duration_or_transferred_bytes()
    -> Result<(), Box<dyn std::error::Error>> {
        let tid = Uuid::new_v4();
        let raw = format!(
            r#"
[[entries]]
timestamp_unix_secs = 1765972800
total_bytes = 4096
transfer_id = "{tid}"
peer_id = "12D3KooWQ4hvpu58c3LV1WayGNMdxHQSM4WXvd9HTqMsfw9pJ3UH"
file_name = "legacy.bin"
outcome = "completed"
direction = "incoming"
"#
        );
        let doc: HistoryDocument = toml::from_str(&raw)?;
        assert_eq!(doc.entries.len(), 1);
        assert_eq!(doc.entries[0].transferred_bytes, 0);
        assert_eq!(doc.entries[0].duration_ms, 0);
        Ok(())
    }

    /// Проверяет пустой результат при отсутствии `history.toml` и ошибку парсинга битого файла.
    #[tokio::test]
    async fn handles_missing_and_corrupted_history_files() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = crate::test_utils::TestDir::new()?;
        let missing = dir.path.join("missing.toml");
        assert!(
            load_history(&missing, DEFAULT_HISTORY_LIMIT)
                .await?
                .is_empty()
        );

        let broken = dir.path.join("broken.toml");
        fs::write(&broken, "[[entries]\nnot_valid = true").await?;
        assert!(matches!(
            load_history(&broken, DEFAULT_HISTORY_LIMIT).await,
            Err(ConfigError::Parse { .. })
        ));
        Ok(())
    }

    /// Проверяет форматирование дат в високосный год (`29 февраля`) и на границе года (`31 декабря`).
    #[test]
    fn formats_leap_day_and_year_end_timestamps() {
        // 2024-02-29 12:34:00 UTC
        assert_eq!(format_utc_timestamp(1_709_210_040), "29.02.2024 12:34 UTC");
        // 2023-12-31 23:59:00 UTC
        assert_eq!(format_utc_timestamp(1_704_067_140), "31.12.2023 23:59 UTC");
    }
}
