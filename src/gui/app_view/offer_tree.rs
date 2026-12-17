//! Дерево файлов входящего предложения и вспомогательные функции форматирования передачи.

use crate::app::handle::{TransferStage, TransferStatusView};
use crate::gui::i18n::{UiLocale, format_bytes};

/// Строка плоского представления дерева файлов во входящем запросе.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfferTreeRow {
    pub size: u64,
    pub depth: usize,
    pub name: String,
    pub relative_path: String,
    pub is_dir: bool,
}

/// Дерево файлов и папок во входящем запросе со сводными счётчиками.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfferFileTree {
    pub total_bytes: u64,
    pub total_files: usize,
    pub total_folders: usize,
    pub rows: Vec<OfferTreeRow>,
}

/// Промежуточный узел для детерминированной сборки иерархии папок и файлов.
#[derive(Default)]
struct OfferTreeNode {
    size: u64,
    children: std::collections::BTreeMap<(bool, String), OfferTreeNode>,
}

impl OfferTreeNode {
    fn insert(&mut self, parts: &[&str], size: u64) {
        let Some((&head, tail)) = parts.split_first() else {
            return;
        };
        let is_dir = !tail.is_empty();
        // Ключ группирует папки отдельно от файлов; внутри групп порядок алфавитный.
        let key = (!is_dir, head.to_owned());
        let child = self.children.entry(key).or_default();
        if is_dir {
            child.insert(tail, size);
        } else {
            child.size = child.size.saturating_add(size);
        }
    }

    fn aggregate_and_flatten(
        &self,
        depth: usize,
        parent_rel: &str,
        rows: &mut Vec<OfferTreeRow>,
        total_files: &mut usize,
        total_folders: &mut usize,
    ) -> u64 {
        let mut sum_bytes: u64 = 0;

        for ((is_file_flag, name), child) in &self.children {
            let is_dir = !*is_file_flag;
            let rel_path = if parent_rel.is_empty() {
                name.clone()
            } else {
                format!("{parent_rel}/{name}")
            };
            if is_dir {
                *total_folders = total_folders.saturating_add(1);
                let row_idx = rows.len();
                rows.push(OfferTreeRow {
                    size: 0,
                    depth,
                    name: name.clone(),
                    relative_path: rel_path.clone(),
                    is_dir: true,
                });
                let dir_bytes = child.aggregate_and_flatten(
                    depth + 1,
                    &rel_path,
                    rows,
                    total_files,
                    total_folders,
                );
                rows[row_idx].size = dir_bytes;
                sum_bytes = sum_bytes.saturating_add(dir_bytes);
            } else {
                *total_files = total_files.saturating_add(1);
                rows.push(OfferTreeRow {
                    size: child.size,
                    depth,
                    name: name.clone(),
                    relative_path: rel_path,
                    is_dir: false,
                });
                sum_bytes = sum_bytes.saturating_add(child.size);
            }
        }

        sum_bytes
    }
}

/// Строит отсортированное дерево папок и файлов из пар `(относительный путь, размер)`.
pub fn build_offer_file_tree(entries: &[(&str, u64)]) -> OfferFileTree {
    let mut root = OfferTreeNode::default();
    for &(raw_path, size) in entries {
        let parts: Vec<&str> = raw_path
            .split(['/', '\\'])
            .filter(|seg| !seg.is_empty() && *seg != ".")
            .collect();
        if !parts.is_empty() {
            root.insert(&parts, size);
        }
    }

    let mut rows = Vec::new();
    let mut total_files = 0;
    let mut total_folders = 0;
    let total_bytes =
        root.aggregate_and_flatten(0, "", &mut rows, &mut total_files, &mut total_folders);

    OfferFileTree {
        total_bytes,
        total_files,
        total_folders,
        rows,
    }
}

/// Форматирует размер входящего запроса с учётом локали (от 1 МиБ дополнительно указывает размер в КиБ).
pub fn format_offer_size(bytes: u64, locale: &UiLocale) -> String {
    if bytes >= 1024 * 1024 {
        let kib = bytes as f64 / 1024.0;
        format!(
            "{kib:.0} {} ({})",
            locale.unit_kib,
            format_bytes(bytes, locale)
        )
    } else {
        format_bytes(bytes, locale)
    }
}

/// Вычисляет процент прогресса в диапазоне `0.0..=100.0` (для пустого файла после завершения — 100%).
pub fn compute_progress_percent(transfer: &TransferStatusView) -> f32 {
    if transfer.total_bytes == 0 {
        return match transfer.stage {
            TransferStage::Completed => 100.0,
            _ => 0.0,
        };
    }

    ((transfer.bytes_transferred as f64 / transfer.total_bytes as f64) * 100.0).clamp(0.0, 100.0)
        as f32
}
