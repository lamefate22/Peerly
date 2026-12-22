//! Конечный автомат одной активной файловой сессии и проверка параметров обмена.

use crate::app::handle::{
    PendingOfferView, TransferDirection, TransferFileView, TransferStage, TransferStatusView,
};
use crate::errors::{App, PeerlyError, Storage};
use crate::network::model::protocol::{OfferEntry, RESUME_STATE_SKIPPED};
use crate::storage::chunker::MAX_CHUNK_SIZE;
use crate::storage::manifest::{PreparedBatch, resolve_destination_path};
pub use crate::storage::manifest::{validate_file_name, validate_relative_path};
use crate::storage::resume::FileResumeState;
use libp2p::PeerId;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

/// Описатель одного файла внутри активной сессии (одиночной или пакетной).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionEntry {
    pub file_size: u64,
    pub total_chunks: u64,
    pub file_hash: [u8; 32],
    pub relative_path: String,
    pub source_path: Option<PathBuf>,
    pub resume_state: FileResumeState,
}

/// Строит кэшируемый снимок `TransferFileView` для UI-дерева предложения и отчёта.
fn build_file_views(entries: &[SessionEntry]) -> Arc<[TransferFileView]> {
    entries
        .iter()
        .map(|entry| TransferFileView {
            file_size: entry.file_size,
            relative_path: entry.relative_path.clone(),
            file_hash_hex: format_blake3_hex(&entry.file_hash),
        })
        .collect::<Vec<_>>()
        .into()
}

/// Безопасно преобразует индекс файла в `usize` и возвращает метаданные из списка.
fn session_entry_at(
    entries: &[SessionEntry],
    file_index: u32,
) -> Result<&SessionEntry, PeerlyError> {
    let total_files = entries.len();
    usize::try_from(file_index)
        .ok()
        .and_then(|idx| entries.get(idx))
        .ok_or_else(|| {
            Storage::FileIndexOutOfBounds {
                index: file_index,
                total_files,
            }
            .into()
        })
}

/// Фиксирует прошедшее время передачи в миллисекундах при переходе в терминальное состояние.
fn finish_elapsed(started_at: &mut Option<Instant>, elapsed_ms: &mut u64) {
    if let Some(started) = started_at.take() {
        *elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    }
}

/// Возвращает текущее или зафиксированное время передачи в миллисекундах.
fn current_elapsed_ms(started_at: Option<Instant>, elapsed_ms: u64) -> u64 {
    match started_at {
        Some(started) => u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        None => elapsed_ms,
    }
}

/// Форматирует 32-байтовый BLAKE3-хэш в шестнадцатеричную строку в нижнем регистре.
pub fn format_blake3_hex(hash: &[u8; 32]) -> String {
    use std::fmt::Write as _;

    let mut hex = String::with_capacity(64);
    for byte in hash {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Согласует итоговый размер чанка между предложением отправителя и локальным пределом получателя.
pub fn negotiate_chunk_size(offered_max: u64, local_max: u64) -> Result<u64, PeerlyError> {
    let agreed = offered_max.min(local_max).min(MAX_CHUNK_SIZE);
    if agreed == 0 {
        return Err(Storage::InvalidChunkSize { chunk_size: 0 }.into());
    }
    Ok(agreed)
}

/// Этап исходящей передачи на стороне отправителя файла.
#[derive(Debug, Clone, PartialEq, Eq)]
enum OutgoingStage {
    Preparing,
    WaitingDecision,
    Starting,
    Transferring,
    Completed,
    Cancelled,
    Failed(String),
}

impl OutgoingStage {
    fn as_name(&self) -> &'static str {
        match self {
            Self::Preparing => "Preparing",
            Self::WaitingDecision => "WaitingDecision",
            Self::Starting => "Starting",
            Self::Transferring => "Transferring",
            Self::Completed => "Completed",
            Self::Cancelled => "Cancelled",
            Self::Failed(_) => "Failed",
        }
    }

    fn to_view_stage(&self) -> TransferStage {
        match self {
            Self::Preparing => TransferStage::Preparing,
            Self::WaitingDecision => TransferStage::WaitingDecision,
            Self::Starting => TransferStage::Starting,
            Self::Transferring => TransferStage::Transferring,
            Self::Completed => TransferStage::Completed,
            Self::Cancelled => TransferStage::Cancelled,
            Self::Failed(reason) => TransferStage::Failed(reason.clone()),
        }
    }
}

/// Состояние исходящей передачи файла (сторона отправителя A).
#[derive(Debug, Clone)]
pub struct OutgoingSession {
    file_size: u64,
    chunk_size: u64,
    total_chunks: u64,
    chunks_sent: u64,
    bytes_sent: u64,
    elapsed_ms: u64,
    file_hash: [u8; 32],
    transfer_id: Uuid,
    peer_id: PeerId,
    skipped_files: usize,
    resumed_files: usize,
    current_file_index: u32,
    source_path: PathBuf,
    file_name: String,
    entries: Vec<SessionEntry>,
    cached_entries: Arc<[TransferFileView]>,
    last_served_cursor: Option<(u32, u64)>,
    started_at: Option<Instant>,
    stage: OutgoingStage,
    reconnecting: bool,
}

impl OutgoingSession {
    /// Создаёт исходящую сессию на этапе подготовки хэша и размера источника.
    pub fn new_preparing(
        transfer_id: Uuid,
        peer_id: PeerId,
        source_path: PathBuf,
        file_name: String,
    ) -> Self {
        Self {
            file_size: 0,
            chunk_size: 0,
            total_chunks: 0,
            chunks_sent: 0,
            bytes_sent: 0,
            elapsed_ms: 0,
            file_hash: [0u8; 32],
            transfer_id,
            peer_id,
            skipped_files: 0,
            resumed_files: 0,
            current_file_index: 0,
            source_path,
            file_name,
            entries: Vec::new(),
            cached_entries: Arc::from([]),
            last_served_cursor: None,
            started_at: None,
            stage: OutgoingStage::Preparing,
            reconnecting: false,
        }
    }

    /// Фиксирует параметры одиночного источника и переводит сессию в ожидание решения получателя.
    #[cfg(test)]
    pub fn mark_offer_sent(
        &mut self,
        file_size: u64,
        file_hash: [u8; 32],
    ) -> Result<(), PeerlyError> {
        if !matches!(self.stage, OutgoingStage::Preparing) {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "mark_offer_sent",
            }
            .into());
        }

        self.file_size = file_size;
        self.file_hash = file_hash;
        self.entries = vec![SessionEntry {
            file_size,
            total_chunks: 0,
            file_hash,
            relative_path: self.file_name.clone(),
            source_path: Some(self.source_path.clone()),
            resume_state: FileResumeState::Fresh,
        }];
        self.cached_entries = build_file_views(&self.entries);
        self.stage = OutgoingStage::WaitingDecision;
        Ok(())
    }

    /// Фиксирует параметры подготовленного пакета файлов/папок и переводит сессию в ожидание решения.
    pub fn mark_batch_offer_sent(&mut self, batch: PreparedBatch) -> Result<(), PeerlyError> {
        if !matches!(self.stage, OutgoingStage::Preparing) {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "mark_batch_offer_sent",
            }
            .into());
        }

        self.file_size = batch.total_bytes;
        self.file_hash = batch.batch_hash;
        self.file_name = batch.root_label;
        if let Some(first) = batch.entries.first() {
            self.source_path = first.source_path.clone();
        }
        self.entries = batch
            .entries
            .into_iter()
            .map(|entry| SessionEntry {
                file_size: entry.file_size,
                total_chunks: 0,
                file_hash: entry.file_hash,
                relative_path: entry.relative_path,
                source_path: Some(entry.source_path),
                resume_state: FileResumeState::Fresh,
            })
            .collect();
        self.cached_entries = build_file_views(&self.entries);
        self.stage = OutgoingStage::WaitingDecision;
        Ok(())
    }

    /// Сохраняет согласованный размер чанка после `Accept` и готовится к `StartTransfer`.
    #[cfg(test)]
    pub fn accept_and_prepare(&mut self, chunk_size: u64) -> Result<(), PeerlyError> {
        self.accept_and_prepare_with_resume(chunk_size, &[])
    }

    /// Сохраняет размер чанка и карту уже имеющихся у получателя файлов/чанков из `Accept`.
    pub fn accept_and_prepare_with_resume(
        &mut self,
        chunk_size: u64,
        resume_chunks: &[u64],
    ) -> Result<(), PeerlyError> {
        if !matches!(self.stage, OutgoingStage::WaitingDecision) {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "accept_and_prepare",
            }
            .into());
        }
        if chunk_size == 0 || chunk_size > MAX_CHUNK_SIZE {
            return Err(Storage::InvalidChunkSize { chunk_size }.into());
        }

        self.chunk_size = chunk_size;
        let mut sum_chunks: u64 = 0;
        let mut pre_chunks: u64 = 0;
        let mut pre_bytes: u64 = 0;
        let mut skipped_files: usize = 0;
        let mut resumed_files: usize = 0;
        let mut first_pending_idx: Option<u32> = None;

        for (idx, entry) in self.entries.iter_mut().enumerate() {
            entry.total_chunks = entry.file_size.div_ceil(chunk_size);
            sum_chunks = sum_chunks.saturating_add(entry.total_chunks);
            let marker = resume_chunks.get(idx).copied().unwrap_or(0);
            if marker == RESUME_STATE_SKIPPED {
                entry.resume_state = FileResumeState::SkipVerified;
                skipped_files = skipped_files.saturating_add(1);
                pre_chunks = pre_chunks.saturating_add(entry.total_chunks);
                pre_bytes = pre_bytes.saturating_add(entry.file_size);
            } else if marker > 0 {
                let done = marker.min(entry.total_chunks);
                entry.resume_state = FileResumeState::Partial {
                    completed_chunks: done,
                };
                resumed_files = resumed_files.saturating_add(1);
                pre_chunks = pre_chunks.saturating_add(done);
                pre_bytes =
                    pre_bytes.saturating_add(done.saturating_mul(chunk_size).min(entry.file_size));
                if first_pending_idx.is_none() {
                    first_pending_idx = u32::try_from(idx).ok();
                }
            } else {
                entry.resume_state = FileResumeState::Fresh;
                if first_pending_idx.is_none() {
                    first_pending_idx = u32::try_from(idx).ok();
                }
            }
        }
        self.total_chunks = sum_chunks;
        self.chunks_sent = pre_chunks.min(sum_chunks);
        self.bytes_sent = pre_bytes.min(self.file_size);
        self.skipped_files = skipped_files;
        self.resumed_files = resumed_files;
        self.current_file_index = first_pending_idx
            .unwrap_or_else(|| u32::try_from(self.entries.len()).unwrap_or(u32::MAX));
        self.last_served_cursor = None;
        self.started_at = Some(Instant::now());
        self.elapsed_ms = 0;
        self.stage = OutgoingStage::Starting;
        Ok(())
    }

    /// Фиксирует подтверждение `StartTransfer` от получателя.
    pub fn mark_start_acknowledged(&mut self) -> Result<(), PeerlyError> {
        match self.stage {
            OutgoingStage::Starting => {
                self.stage = OutgoingStage::Transferring;
                Ok(())
            }
            // Если первый GetChunk пришёл раньше Ack на StartTransfer, это допустимый порядок.
            OutgoingStage::Transferring => Ok(()),
            _ => Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "mark_start_acknowledged",
            }
            .into()),
        }
    }

    /// Возвращает метаданные исходного файла по индексу в пакете.
    pub fn entry(&self, file_index: u32) -> Result<&SessionEntry, PeerlyError> {
        session_entry_at(&self.entries, file_index)
    }

    /// Возвращает список файлов в формате сетевого предложения `FileOfferRequest`.
    pub fn offer_entries(&self) -> Vec<OfferEntry> {
        self.entries
            .iter()
            .map(|entry| OfferEntry {
                file_size: entry.file_size,
                file_hash: entry.file_hash,
                relative_path: entry.relative_path.clone(),
            })
            .collect()
    }

    /// Регистрирует выдачу запрошенного чанка конкретного файла получателю (идемпотентно при ретраях).
    pub fn record_chunk_served_in_file(
        &mut self,
        file_index: u32,
        chunk_index: u64,
        chunk_len: u64,
    ) -> Result<(), PeerlyError> {
        if !matches!(
            self.stage,
            OutgoingStage::Starting | OutgoingStage::Transferring
        ) {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "record_chunk_served",
            }
            .into());
        }
        let entry = session_entry_at(&self.entries, file_index)?;
        if chunk_index >= entry.total_chunks {
            return Err(Storage::ChunkIndexOutOfBounds {
                index: chunk_index,
                total_chunks: entry.total_chunks,
            }
            .into());
        }

        self.stage = OutgoingStage::Transferring;
        self.current_file_index = file_index;
        // Пропущенные и уже принятые при докачке чанки учтены в accept_with_resume;
        // повторный запрос такого чанка не должен двигать прогресс вперёд.
        let already_accounted = match entry.resume_state {
            FileResumeState::SkipVerified => true,
            FileResumeState::Partial { completed_chunks } => chunk_index < completed_chunks,
            FileResumeState::Fresh => false,
        };
        if already_accounted {
            tracing::debug!(
                file_index,
                chunk_index,
                "Ignoring already-resumed chunk in outgoing progress counter"
            );
            return Ok(());
        }
        let is_forward_progress = self
            .last_served_cursor
            .is_none_or(|prev| (file_index, chunk_index) > prev);
        if is_forward_progress {
            self.last_served_cursor = Some((file_index, chunk_index));
            self.chunks_sent = self.chunks_sent.saturating_add(1).min(self.total_chunks);
            self.bytes_sent = self
                .bytes_sent
                .saturating_add(chunk_len)
                .min(self.file_size);
        }
        Ok(())
    }

    /// Регистрирует выдачу чанка первого файла (упрощённый метод для одиночных тестов).
    #[cfg(test)]
    pub fn record_chunk_served(
        &mut self,
        chunk_index: u64,
        chunk_len: u64,
    ) -> Result<(), PeerlyError> {
        self.record_chunk_served_in_file(0, chunk_index, chunk_len)
    }

    /// Завершает исходящую передачу после получения `Complete` от получателя.
    pub fn mark_completed(&mut self) -> Result<(), PeerlyError> {
        if !matches!(
            self.stage,
            OutgoingStage::Starting | OutgoingStage::Transferring
        ) || self.chunks_sent < self.total_chunks
        {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "mark_completed",
            }
            .into());
        }

        self.chunks_sent = self.total_chunks;
        self.bytes_sent = self.file_size;
        finish_elapsed(&mut self.started_at, &mut self.elapsed_ms);
        self.reconnecting = false;
        self.stage = OutgoingStage::Completed;
        Ok(())
    }

    /// Переводит сессию в состояние отмены, если она ещё не завершена.
    pub fn mark_cancelled(&mut self) {
        if !self.is_terminal() {
            finish_elapsed(&mut self.started_at, &mut self.elapsed_ms);
            self.reconnecting = false;
            self.stage = OutgoingStage::Cancelled;
        }
    }

    /// Переводит сессию в состояние ошибки, если она ещё не завершена.
    pub fn mark_failed(&mut self, reason: String) {
        if !self.is_terminal() {
            finish_elapsed(&mut self.started_at, &mut self.elapsed_ms);
            self.reconnecting = false;
            self.stage = OutgoingStage::Failed(reason);
        }
    }

    /// Возвращает `true`, если передача уже принята получателем и находится в фазе обмена.
    pub fn is_post_decision_active(&self) -> bool {
        matches!(
            self.stage,
            OutgoingStage::Starting | OutgoingStage::Transferring
        )
    }

    /// Возвращает `true`, если отправитель ожидает подтверждения `StartTransfer`.
    pub fn is_starting(&self) -> bool {
        matches!(self.stage, OutgoingStage::Starting)
    }

    /// Возвращает `true`, если сессия сейчас ждёт восстановления оборвавшегося соединения.
    pub fn is_reconnecting(&self) -> bool {
        self.reconnecting && !self.is_terminal()
    }

    /// Переключает временный статус переподключения на нетерминальной сессии.
    pub fn set_reconnecting(&mut self, reconnecting: bool) {
        if !self.is_terminal() {
            self.reconnecting = reconnecting;
        }
    }

    /// Возвращает `true`, если сессия находится в терминальном состоянии.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.stage,
            OutgoingStage::Completed | OutgoingStage::Cancelled | OutgoingStage::Failed(_)
        )
    }

    /// Возвращает идентификатор передачи.
    pub fn transfer_id(&self) -> Uuid {
        self.transfer_id
    }

    /// Возвращает `PeerId` получателя.
    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    /// Возвращает согласованный размер чанка.
    pub fn chunk_size(&self) -> u64 {
        self.chunk_size
    }

    /// Возвращает текущий этап исходящей сессии без клонирования метаданных.
    pub fn stage(&self) -> TransferStage {
        if self.is_reconnecting() {
            TransferStage::Reconnecting
        } else {
            self.stage.to_view_stage()
        }
    }

    /// Формирует снимок статуса для интерфейса.
    pub fn to_status_view(&self) -> TransferStatusView {
        let ready = !matches!(self.stage, OutgoingStage::Preparing);
        let current_idx = usize::try_from(self.current_file_index).unwrap_or(usize::MAX);
        let current_file_name = self
            .entries
            .get(current_idx)
            .map_or_else(|| self.file_name.clone(), |e| e.relative_path.clone());
        let files_completed = if matches!(self.stage, OutgoingStage::Completed) {
            self.entries.len()
        } else {
            current_idx.min(self.entries.len())
        };
        TransferStatusView {
            bytes_transferred: self.bytes_sent,
            total_bytes: self.file_size,
            chunks_done: self.chunks_sent,
            total_chunks: self.total_chunks,
            duration_ms: current_elapsed_ms(self.started_at, self.elapsed_ms),
            files_completed,
            skipped_files: self.skipped_files,
            resumed_files: self.resumed_files,
            transfer_id: self.transfer_id,
            peer_id: self.peer_id,
            direction: TransferDirection::Outgoing,
            stage: self.stage(),
            file_name: self.file_name.clone(),
            current_file_name,
            file_hash_hex: ready.then(|| format_blake3_hex(&self.file_hash)),
            destination_path: None,
            entries: Arc::clone(&self.cached_entries),
        }
    }
}

/// Этап входящей передачи на стороне получателя файла.
#[derive(Debug, Clone, PartialEq, Eq)]
enum IncomingStage {
    WaitingDecision,
    Starting,
    Transferring,
    Verifying,
    WaitingCompleteAck,
    Completed,
    Cancelled,
    Failed(String),
}

impl IncomingStage {
    fn as_name(&self) -> &'static str {
        match self {
            Self::WaitingDecision => "WaitingDecision",
            Self::Starting => "Starting",
            Self::Transferring => "Transferring",
            Self::Verifying => "Verifying",
            Self::WaitingCompleteAck => "WaitingCompleteAck",
            Self::Completed => "Completed",
            Self::Cancelled => "Cancelled",
            Self::Failed(_) => "Failed",
        }
    }

    fn to_view_stage(&self) -> TransferStage {
        match self {
            Self::WaitingDecision => TransferStage::WaitingDecision,
            Self::Starting => TransferStage::Starting,
            Self::Transferring => TransferStage::Transferring,
            Self::Verifying | Self::WaitingCompleteAck => TransferStage::Verifying,
            Self::Completed => TransferStage::Completed,
            Self::Cancelled => TransferStage::Cancelled,
            Self::Failed(reason) => TransferStage::Failed(reason.clone()),
        }
    }
}

/// Следующий шаг получателя внутри текущей активной файловой сессии.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncomingStep {
    /// Запросить указанный чанк файла у отправителя.
    RequestChunk { file_index: u32, chunk_index: u64 },
    /// Завершить, проверить по BLAKE3 и опубликовать указанный файл.
    FinalizeFile { file_index: u32 },
    /// Все файлы уже проверены и пропущены — сразу завершить передачу на стороне отправителя.
    CompleteBatch,
}

/// Описание следующего файла пакетной загрузки после завершения предыдущего.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NextIncomingFile {
    pub file_size: u64,
    pub chunk_size: u64,
    pub file_index: u32,
    pub dest_path: PathBuf,
    pub truncate: bool,
}

/// Действие получателя при восстановлении разорванного соединения.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncomingResumeAction {
    /// Запросить следующий недостающий чанк у отправителя.
    RequestChunk { file_index: u32, chunk_index: u64 },
    /// Повторно отправить `Complete` для подтверждения завершения.
    SendComplete,
}

/// Состояние входящей передачи файлов (сторона получателя B).
#[derive(Debug, Clone)]
pub struct IncomingSession {
    file_size: u64,
    chunk_size: u64,
    total_chunks: u64,
    chunks_received: u64,
    next_chunk_index: u64,
    bytes_received: u64,
    elapsed_ms: u64,
    file_hash: [u8; 32],
    transfer_id: Uuid,
    peer_id: PeerId,
    skipped_files: usize,
    resumed_files: usize,
    current_file_index: u32,
    destination_dir: Option<PathBuf>,
    destination_path: Option<PathBuf>,
    file_name: String,
    entries: Vec<SessionEntry>,
    cached_entries: Arc<[TransferFileView]>,
    started_at: Option<Instant>,
    stage: IncomingStage,
    reconnecting: bool,
}

impl IncomingSession {
    /// Создаёт входящую сессию для одиночного файла (упрощённый конструктор).
    #[cfg(test)]
    pub fn from_offer(
        transfer_id: Uuid,
        peer_id: PeerId,
        file_name: String,
        file_size: u64,
        file_hash: [u8; 32],
    ) -> Result<Self, PeerlyError> {
        Self::from_batch_offer(
            transfer_id,
            peer_id,
            file_name,
            file_size,
            file_hash,
            Vec::new(),
        )
    }

    /// Создаёт входящую сессию для пакетного или одиночного предложения с проверкой всех путей.
    pub fn from_batch_offer(
        transfer_id: Uuid,
        peer_id: PeerId,
        root_label: String,
        total_bytes: u64,
        batch_hash: [u8; 32],
        offer_entries: Vec<OfferEntry>,
    ) -> Result<Self, PeerlyError> {
        validate_file_name(&root_label)?;
        let entries = if offer_entries.is_empty() {
            vec![SessionEntry {
                file_size: total_bytes,
                total_chunks: 0,
                file_hash: batch_hash,
                relative_path: root_label.clone(),
                source_path: None,
                resume_state: FileResumeState::Fresh,
            }]
        } else {
            if offer_entries.len() > crate::storage::manifest::MAX_BATCH_FILES {
                return Err(Storage::TooManyFiles {
                    count: offer_entries.len(),
                }
                .into());
            }
            let mut seen = HashSet::with_capacity(offer_entries.len());
            let mut sum_bytes: u64 = 0;
            let mut built = Vec::with_capacity(offer_entries.len());
            for entry in offer_entries {
                validate_relative_path(&entry.relative_path)?;
                if !seen.insert(entry.relative_path.clone()) {
                    return Err(Storage::DuplicateRelativePath {
                        path: entry.relative_path,
                    }
                    .into());
                }
                sum_bytes =
                    sum_bytes
                        .checked_add(entry.file_size)
                        .ok_or(Storage::TotalSizeOverflow {
                            file_size: entry.file_size,
                        })?;
                built.push(SessionEntry {
                    file_size: entry.file_size,
                    total_chunks: 0,
                    file_hash: entry.file_hash,
                    relative_path: entry.relative_path,
                    source_path: None,
                    resume_state: FileResumeState::Fresh,
                });
            }
            if sum_bytes != total_bytes {
                return Err(Storage::FileSizeMismatch {
                    path: PathBuf::from(&root_label),
                    expected: total_bytes,
                    actual: sum_bytes,
                }
                .into());
            }
            built
        };

        let cached_entries = build_file_views(&entries);
        Ok(Self {
            file_size: total_bytes,
            chunk_size: 0,
            total_chunks: 0,
            chunks_received: 0,
            next_chunk_index: 0,
            bytes_received: 0,
            elapsed_ms: 0,
            file_hash: batch_hash,
            transfer_id,
            peer_id,
            skipped_files: 0,
            resumed_files: 0,
            current_file_index: 0,
            destination_dir: None,
            destination_path: None,
            file_name: root_label,
            entries,
            cached_entries,
            started_at: None,
            stage: IncomingStage::WaitingDecision,
            reconnecting: false,
        })
    }

    /// Фиксирует согласие пользователя (без заранее рассчитанного плана докачки, для тестов).
    #[cfg(test)]
    pub fn accept(
        &mut self,
        destination_dir: &Path,
        chunk_size: u64,
    ) -> Result<PathBuf, PeerlyError> {
        self.accept_with_resume(destination_dir, chunk_size, &[])
    }

    /// Фиксирует согласие пользователя, папку назначения, размер чанка и план пропуска/докачки.
    pub fn accept_with_resume(
        &mut self,
        destination_dir: &Path,
        chunk_size: u64,
        resume_states: &[FileResumeState],
    ) -> Result<PathBuf, PeerlyError> {
        if !matches!(self.stage, IncomingStage::WaitingDecision) {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "accept",
            }
            .into());
        }
        if chunk_size == 0 || chunk_size > MAX_CHUNK_SIZE {
            return Err(Storage::InvalidChunkSize { chunk_size }.into());
        }

        self.chunk_size = chunk_size;
        let mut sum_chunks: u64 = 0;
        let mut pre_chunks: u64 = 0;
        let mut pre_bytes: u64 = 0;
        let mut skipped_files: usize = 0;
        let mut resumed_files: usize = 0;
        let mut first_pending: Option<(u32, u64)> = None;

        for (idx, entry) in self.entries.iter_mut().enumerate() {
            entry.total_chunks = entry.file_size.div_ceil(chunk_size);
            sum_chunks = sum_chunks.saturating_add(entry.total_chunks);
            let state = resume_states
                .get(idx)
                .copied()
                .unwrap_or(FileResumeState::Fresh);
            entry.resume_state = state;

            match state {
                FileResumeState::SkipVerified => {
                    skipped_files = skipped_files.saturating_add(1);
                    pre_chunks = pre_chunks.saturating_add(entry.total_chunks);
                    pre_bytes = pre_bytes.saturating_add(entry.file_size);
                }
                FileResumeState::Partial { completed_chunks } => {
                    let done = completed_chunks.min(entry.total_chunks);
                    entry.resume_state = FileResumeState::Partial {
                        completed_chunks: done,
                    };
                    if done > 0 {
                        resumed_files = resumed_files.saturating_add(1);
                        pre_chunks = pre_chunks.saturating_add(done);
                        pre_bytes = pre_bytes
                            .saturating_add(done.saturating_mul(chunk_size).min(entry.file_size));
                    }
                    if first_pending.is_none() {
                        first_pending = Some((u32::try_from(idx).unwrap_or(u32::MAX), done));
                    }
                }
                FileResumeState::Fresh => {
                    if first_pending.is_none() {
                        first_pending = Some((u32::try_from(idx).unwrap_or(u32::MAX), 0));
                    }
                }
            }
        }

        self.total_chunks = sum_chunks;
        self.chunks_received = pre_chunks.min(sum_chunks);
        self.bytes_received = pre_bytes.min(self.file_size);
        self.skipped_files = skipped_files;
        self.resumed_files = resumed_files;
        match first_pending {
            Some((idx, next_chunk)) => {
                self.current_file_index = idx;
                self.next_chunk_index = next_chunk;
            }
            None => {
                self.current_file_index = u32::try_from(self.entries.len()).unwrap_or(u32::MAX);
                self.next_chunk_index = 0;
            }
        }
        self.destination_dir = Some(destination_dir.to_path_buf());

        let destination_path = if self.entries.len() == 1 {
            resolve_destination_path(destination_dir, &self.entries[0].relative_path)?
        } else {
            destination_dir.to_path_buf()
        };
        self.destination_path = Some(destination_path.clone());
        self.started_at = Some(Instant::now());
        self.elapsed_ms = 0;
        self.stage = IncomingStage::Starting;
        Ok(destination_path)
    }

    /// Кодирует карту докачки по всем файлам для ответа `FileOfferResponse::Accept`.
    pub fn resume_chunks_payload(&self) -> Vec<u64> {
        let has_non_fresh = self
            .entries
            .iter()
            .any(|e| !matches!(e.resume_state, FileResumeState::Fresh));
        if !has_non_fresh {
            return Vec::new();
        }
        self.entries
            .iter()
            .map(|e| match e.resume_state {
                FileResumeState::SkipVerified => RESUME_STATE_SKIPPED,
                FileResumeState::Partial { completed_chunks } => completed_chunks,
                FileResumeState::Fresh => 0,
            })
            .collect()
    }

    /// Возвращает индекс следующей ожидающей скачивания записи и её режим подготовки временного файла.
    pub fn next_chunk_index(&self) -> u64 {
        self.next_chunk_index
    }

    /// Возвращает число пропущенных уже проверенных файлов и докачиваемых файлов.
    pub fn resume_counters(&self) -> (usize, usize) {
        (self.skipped_files, self.resumed_files)
    }

    /// Переводит принятую пакетную или одиночную сессию в активную загрузку.
    pub fn start_batch(&mut self) -> Result<IncomingStep, PeerlyError> {
        match self.stage {
            IncomingStage::Starting => {
                let current_idx = usize::try_from(self.current_file_index).unwrap_or(usize::MAX);
                let Some(entry) = self.entries.get(current_idx) else {
                    self.stage = IncomingStage::WaitingCompleteAck;
                    return Ok(IncomingStep::CompleteBatch);
                };
                if self.next_chunk_index >= entry.total_chunks {
                    self.stage = IncomingStage::Verifying;
                    Ok(IncomingStep::FinalizeFile {
                        file_index: self.current_file_index,
                    })
                } else {
                    self.stage = IncomingStage::Transferring;
                    Ok(IncomingStep::RequestChunk {
                        file_index: self.current_file_index,
                        chunk_index: self.next_chunk_index,
                    })
                }
            }
            // Повторный StartTransfer не сбрасывает прогресс и не создаёт дубль сессии.
            IncomingStage::Transferring => Ok(IncomingStep::RequestChunk {
                file_index: self.current_file_index,
                chunk_index: self.next_chunk_index,
            }),
            IncomingStage::Verifying => Ok(IncomingStep::FinalizeFile {
                file_index: self.current_file_index,
            }),
            IncomingStage::WaitingCompleteAck => Ok(IncomingStep::CompleteBatch),
            _ => Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "start_batch",
            }
            .into()),
        }
    }

    /// Переводит принятую сессию одиночного файла в загрузку чанков (или сразу к проверке).
    #[cfg(test)]
    pub fn mark_started(&mut self) -> Result<Option<u64>, PeerlyError> {
        match self.start_batch()? {
            IncomingStep::RequestChunk { chunk_index, .. } => Ok(Some(chunk_index)),
            IncomingStep::FinalizeFile { .. } | IncomingStep::CompleteBatch => Ok(None),
        }
    }

    /// Фиксирует запись последовательного чанка конкретного файла и возвращает следующий шаг.
    pub fn record_chunk_written_in_file(
        &mut self,
        file_index: u32,
        chunk_index: u64,
        chunk_len: u64,
    ) -> Result<IncomingStep, PeerlyError> {
        if !matches!(self.stage, IncomingStage::Transferring) {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "record_chunk_written",
            }
            .into());
        }
        let entry = session_entry_at(&self.entries, file_index)?;
        if file_index != self.current_file_index
            || chunk_index != self.next_chunk_index
            || chunk_index >= entry.total_chunks
        {
            return Err(Storage::ChunkIndexOutOfBounds {
                index: chunk_index,
                total_chunks: entry.total_chunks,
            }
            .into());
        }

        self.next_chunk_index += 1;
        self.chunks_received = self
            .chunks_received
            .saturating_add(1)
            .min(self.total_chunks);
        self.bytes_received = self
            .bytes_received
            .saturating_add(chunk_len)
            .min(self.file_size);

        if self.next_chunk_index == entry.total_chunks {
            self.stage = IncomingStage::Verifying;
            Ok(IncomingStep::FinalizeFile { file_index })
        } else {
            Ok(IncomingStep::RequestChunk {
                file_index,
                chunk_index: self.next_chunk_index,
            })
        }
    }

    /// Фиксирует запись последовательного чанка одиночного файла (упрощённый метод для тестов).
    #[cfg(test)]
    pub fn record_chunk_written(
        &mut self,
        chunk_index: u64,
        chunk_len: u64,
    ) -> Result<Option<u64>, PeerlyError> {
        match self.record_chunk_written_in_file(0, chunk_index, chunk_len)? {
            IncomingStep::RequestChunk { chunk_index, .. } => Ok(Some(chunk_index)),
            IncomingStep::FinalizeFile { .. } | IncomingStep::CompleteBatch => Ok(None),
        }
    }

    /// Завершает текущий проверенный файл и возвращает описание следующего (пропуская `SkipVerified`).
    pub fn mark_file_completed(
        &mut self,
        file_index: u32,
    ) -> Result<Option<NextIncomingFile>, PeerlyError> {
        if !matches!(self.stage, IncomingStage::Verifying) || file_index != self.current_file_index
        {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "mark_file_completed",
            }
            .into());
        }

        let mut next_idx_usize = usize::try_from(file_index)
            .unwrap_or(usize::MAX)
            .saturating_add(1);
        while let Some(candidate) = self.entries.get(next_idx_usize) {
            let (next_chunk, truncate) = match candidate.resume_state {
                FileResumeState::SkipVerified => {
                    next_idx_usize = next_idx_usize.saturating_add(1);
                    continue;
                }
                FileResumeState::Partial { completed_chunks } => {
                    (completed_chunks.min(candidate.total_chunks), false)
                }
                FileResumeState::Fresh => (0, true),
            };
            let next_idx = u32::try_from(next_idx_usize).map_err(|_| Storage::TooManyFiles {
                count: next_idx_usize,
            })?;
            let Some(base_dir) = self.destination_dir.as_deref() else {
                return Err(App::InvalidStateTransition {
                    from: self.stage.as_name(),
                    action: "mark_file_completed_no_dir",
                }
                .into());
            };
            let dest_path = resolve_destination_path(base_dir, &candidate.relative_path)?;
            self.current_file_index = next_idx;
            self.next_chunk_index = next_chunk;
            self.stage = if next_chunk >= candidate.total_chunks {
                IncomingStage::Verifying
            } else {
                IncomingStage::Transferring
            };
            return Ok(Some(NextIncomingFile {
                file_index: next_idx,
                dest_path,
                file_size: candidate.file_size,
                chunk_size: self.chunk_size,
                truncate,
            }));
        }

        self.current_file_index = u32::try_from(self.entries.len()).unwrap_or(u32::MAX);
        self.next_chunk_index = 0;
        self.stage = IncomingStage::WaitingCompleteAck;
        Ok(None)
    }

    /// Возвращает элементы манифеста, BLAKE3-хэш указанного файла и число чанков для планирования шага.
    pub fn entry(&self, file_index: u32) -> Result<&SessionEntry, PeerlyError> {
        session_entry_at(&self.entries, file_index)
    }

    /// Фиксирует успешную проверку итогового файла и отправку `Complete`.
    #[cfg(test)]
    pub fn mark_verified(&mut self) -> Result<(), PeerlyError> {
        if !matches!(self.stage, IncomingStage::Verifying) {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "mark_verified",
            }
            .into());
        }

        self.stage = IncomingStage::WaitingCompleteAck;
        Ok(())
    }

    /// Фиксирует получение подтверждения `Ack` на `Complete` от отправителя.
    pub fn mark_completed(&mut self) -> Result<(), PeerlyError> {
        if !matches!(self.stage, IncomingStage::WaitingCompleteAck) {
            return Err(App::InvalidStateTransition {
                from: self.stage.as_name(),
                action: "mark_completed",
            }
            .into());
        }

        finish_elapsed(&mut self.started_at, &mut self.elapsed_ms);
        self.reconnecting = false;
        self.stage = IncomingStage::Completed;
        Ok(())
    }

    /// Переводит сессию в состояние отмены, если она ещё не завершена.
    pub fn mark_cancelled(&mut self) {
        if !self.is_terminal() {
            finish_elapsed(&mut self.started_at, &mut self.elapsed_ms);
            self.reconnecting = false;
            self.stage = IncomingStage::Cancelled;
        }
    }

    /// Переводит сессию в состояние ошибки, если она ещё не завершена.
    pub fn mark_failed(&mut self, reason: String) {
        if !self.is_terminal() {
            finish_elapsed(&mut self.started_at, &mut self.elapsed_ms);
            self.reconnecting = false;
            self.stage = IncomingStage::Failed(reason);
        }
    }

    /// Возвращает `true`, если передача уже принята и находится в фазе обмена или проверки.
    pub fn is_post_decision_active(&self) -> bool {
        matches!(
            self.stage,
            IncomingStage::Starting
                | IncomingStage::Transferring
                | IncomingStage::Verifying
                | IncomingStage::WaitingCompleteAck
        )
    }

    /// Возвращает следующее сетевое действие при восстановлении соединения.
    pub fn resume_action(&self) -> Option<IncomingResumeAction> {
        match self.stage {
            IncomingStage::Transferring => Some(IncomingResumeAction::RequestChunk {
                file_index: self.current_file_index,
                chunk_index: self.next_chunk_index,
            }),
            IncomingStage::WaitingCompleteAck => Some(IncomingResumeAction::SendComplete),
            IncomingStage::WaitingDecision
            | IncomingStage::Starting
            | IncomingStage::Verifying
            | IncomingStage::Completed
            | IncomingStage::Cancelled
            | IncomingStage::Failed(_) => None,
        }
    }

    /// Возвращает `true`, если сессия сейчас ждёт восстановления оборвавшегося соединения.
    pub fn is_reconnecting(&self) -> bool {
        self.reconnecting && !self.is_terminal()
    }

    /// Переключает временный статус переподключения на нетерминальной сессии.
    pub fn set_reconnecting(&mut self, reconnecting: bool) {
        if !self.is_terminal() {
            self.reconnecting = reconnecting;
        }
    }

    /// Возвращает `true`, если сессия находится в терминальном состоянии.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.stage,
            IncomingStage::Completed | IncomingStage::Cancelled | IncomingStage::Failed(_)
        )
    }

    /// Возвращает идентификатор передачи.
    pub fn transfer_id(&self) -> Uuid {
        self.transfer_id
    }

    /// Возвращает `PeerId` отправителя.
    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    /// Формирует представление ожидающего предложения, пока пользователь не ответил.
    pub fn to_pending_offer_view(&self) -> Option<PendingOfferView> {
        if matches!(self.stage, IncomingStage::WaitingDecision) {
            Some(PendingOfferView {
                file_size: self.file_size,
                transfer_id: self.transfer_id,
                peer_id: self.peer_id,
                file_name: self.file_name.clone(),
                entries: Arc::clone(&self.cached_entries),
            })
        } else {
            None
        }
    }

    /// Возвращает текущий этап входящей сессии без клонирования метаданных.
    pub fn stage(&self) -> TransferStage {
        if self.is_reconnecting() {
            TransferStage::Reconnecting
        } else {
            self.stage.to_view_stage()
        }
    }

    /// Формирует снимок статуса для интерфейса.
    pub fn to_status_view(&self) -> TransferStatusView {
        let current_idx = usize::try_from(self.current_file_index).unwrap_or(usize::MAX);
        let current_file_name = self
            .entries
            .get(current_idx)
            .map_or_else(|| self.file_name.clone(), |e| e.relative_path.clone());
        let files_completed = if matches!(
            self.stage,
            IncomingStage::WaitingCompleteAck | IncomingStage::Completed
        ) {
            self.entries.len()
        } else {
            current_idx.min(self.entries.len())
        };
        TransferStatusView {
            bytes_transferred: self.bytes_received,
            total_bytes: self.file_size,
            chunks_done: self.chunks_received,
            total_chunks: self.total_chunks,
            duration_ms: current_elapsed_ms(self.started_at, self.elapsed_ms),
            files_completed,
            skipped_files: self.skipped_files,
            resumed_files: self.resumed_files,
            transfer_id: self.transfer_id,
            peer_id: self.peer_id,
            direction: TransferDirection::Incoming,
            stage: self.stage(),
            file_name: self.file_name.clone(),
            current_file_name,
            file_hash_hex: Some(format_blake3_hex(&self.file_hash)),
            destination_path: self.destination_path.clone(),
            entries: Arc::clone(&self.cached_entries),
        }
    }
}

/// Единая активная (или недавно завершённая) сессия передачи файла.
#[derive(Debug, Clone)]
pub enum ActiveSession {
    Outgoing(OutgoingSession),
    Incoming(IncomingSession),
}

impl ActiveSession {
    /// Проверяет, можно ли начать новую передачу (предыдущая отсутствует либо завершена).
    pub fn can_start_new(current: &Option<Self>) -> bool {
        match current {
            None => true,
            Some(session) => session.is_terminal(),
        }
    }

    /// Возвращает идентификатор передачи.
    pub fn transfer_id(&self) -> Uuid {
        match self {
            Self::Outgoing(session) => session.transfer_id(),
            Self::Incoming(session) => session.transfer_id(),
        }
    }

    /// Возвращает `PeerId` удалённой стороны.
    pub fn peer_id(&self) -> PeerId {
        match self {
            Self::Outgoing(session) => session.peer_id(),
            Self::Incoming(session) => session.peer_id(),
        }
    }

    /// Возвращает `true`, если передача завершена, отменена или завершилась ошибкой.
    pub fn is_terminal(&self) -> bool {
        match self {
            Self::Outgoing(session) => session.is_terminal(),
            Self::Incoming(session) => session.is_terminal(),
        }
    }

    /// Возвращает текущий этап активной сессии без клонирования метаданных.
    pub fn stage(&self) -> TransferStage {
        match self {
            Self::Outgoing(session) => session.stage(),
            Self::Incoming(session) => session.stage(),
        }
    }

    /// Возвращает `true`, если передача уже прошла этап подтверждения и активна.
    pub fn is_post_decision_active(&self) -> bool {
        match self {
            Self::Outgoing(session) => session.is_post_decision_active(),
            Self::Incoming(session) => session.is_post_decision_active(),
        }
    }

    /// Возвращает `true`, если сессия находится в режиме переподключения после разрыва.
    pub fn is_reconnecting(&self) -> bool {
        match self {
            Self::Outgoing(session) => session.is_reconnecting(),
            Self::Incoming(session) => session.is_reconnecting(),
        }
    }

    /// Переключает временный статус переподключения.
    pub fn set_reconnecting(&mut self, reconnecting: bool) {
        match self {
            Self::Outgoing(session) => session.set_reconnecting(reconnecting),
            Self::Incoming(session) => session.set_reconnecting(reconnecting),
        }
    }

    /// Переводит активную сессию в состояние отмены.
    pub fn cancel(&mut self) {
        match self {
            Self::Outgoing(session) => session.mark_cancelled(),
            Self::Incoming(session) => session.mark_cancelled(),
        }
    }

    /// Переводит активную сессию в состояние ошибки.
    pub fn fail(&mut self, reason: String) {
        match self {
            Self::Outgoing(session) => session.mark_failed(reason),
            Self::Incoming(session) => session.mark_failed(reason),
        }
    }

    /// Возвращает представление ожидающего предложения, если сессия ждёт решения получателя.
    pub fn to_pending_offer_view(&self) -> Option<PendingOfferView> {
        match self {
            Self::Outgoing(_) => None,
            Self::Incoming(session) => session.to_pending_offer_view(),
        }
    }

    /// Формирует снимок статуса для `AppSnapshot`.
    pub fn to_status_view(&self) -> TransferStatusView {
        match self {
            Self::Outgoing(session) => session.to_status_view(),
            Self::Incoming(session) => session.to_status_view(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::chunker::DEFAULT_CHUNK_SIZE;
    use libp2p::identity;

    fn test_peer_id() -> PeerId {
        identity::Keypair::generate_ed25519().public().to_peer_id()
    }

    /// Проверяет фильтрацию небезопасных имён файлов и защиту от path traversal.
    #[test]
    fn validates_safe_and_rejects_unsafe_file_names() {
        assert!(validate_file_name("photo.jpg").is_ok());
        assert!(validate_file_name("archive.tar.gz").is_ok());

        for bad in [
            "",
            ".",
            "..",
            "../secret.txt",
            "dir/file.txt",
            "dir\\file.txt",
            "trailing ",
            "trailing.",
            "CON",
            "nul.txt",
            "bad\0name",
        ] {
            assert!(
                matches!(
                    validate_file_name(bad),
                    Err(PeerlyError::Storage(Storage::InvalidFileName { .. }))
                ),
                "expected invalid file name for {bad:?}"
            );
        }
    }

    /// Проверяет согласование размера чанка в допустимых пределах.
    #[test]
    fn negotiates_chunk_size_within_limits() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(
            negotiate_chunk_size(512 * 1024, DEFAULT_CHUNK_SIZE)?,
            DEFAULT_CHUNK_SIZE
        );
        assert_eq!(
            negotiate_chunk_size(64 * 1024, DEFAULT_CHUNK_SIZE)?,
            64 * 1024
        );
        assert_eq!(
            negotiate_chunk_size(MAX_CHUNK_SIZE * 4, MAX_CHUNK_SIZE * 2)?,
            MAX_CHUNK_SIZE
        );
        assert!(matches!(
            negotiate_chunk_size(0, DEFAULT_CHUNK_SIZE),
            Err(PeerlyError::Storage(Storage::InvalidChunkSize {
                chunk_size: 0
            }))
        ));
        Ok(())
    }

    /// Проверяет полный цикл переходов исходящей сессии и запрет недопустимых переходов.
    #[test]
    fn outgoing_session_transitions_and_guards() -> Result<(), Box<dyn std::error::Error>> {
        let peer = test_peer_id();
        let transfer_id = Uuid::new_v4();
        let mut session = OutgoingSession::new_preparing(
            transfer_id,
            peer,
            PathBuf::from("source/video.mp4"),
            "video.mp4".into(),
        );

        // Нельзя принять до отправки оффера.
        assert!(matches!(
            session.accept_and_prepare(32),
            Err(PeerlyError::App(App::InvalidStateTransition { .. }))
        ));

        session.mark_offer_sent(40, [7u8; 32])?;
        session.accept_and_prepare(32)?;
        session.mark_start_acknowledged()?;
        session.record_chunk_served(0, 32)?;
        session.record_chunk_served(1, 8)?;
        session.mark_completed()?;

        let view = session.to_status_view();
        assert_eq!(view.stage, TransferStage::Completed);
        assert_eq!(view.bytes_transferred, 40);
        assert_eq!(view.chunks_done, 2);
        assert_eq!(view.total_chunks, 2);
        assert_eq!(view.file_hash_hex, Some(format_blake3_hex(&[7u8; 32])));
        assert!(view.destination_path.is_none());
        assert!(session.is_terminal());
        Ok(())
    }

    /// Проверяет цикл входящей сессии (включая пустой файл и последовательность чанков).
    #[test]
    fn incoming_session_handles_chunks_and_empty_file() -> Result<(), Box<dyn std::error::Error>> {
        let peer = test_peer_id();
        let mut session =
            IncomingSession::from_offer(Uuid::new_v4(), peer, "data.bin".into(), 40, [9u8; 32])?;

        assert!(session.to_pending_offer_view().is_some());
        let target = session.accept(Path::new("downloads"), 32)?;
        assert_eq!(target, Path::new("downloads").join("data.bin"));
        assert!(session.to_pending_offer_view().is_none());

        assert_eq!(session.mark_started()?, Some(0));
        // Повторный StartTransfer не должен сбрасывать состояние.
        assert_eq!(session.mark_started()?, Some(0));
        // Внепорядковый индекс отклоняется.
        assert!(matches!(
            session.record_chunk_written(1, 8),
            Err(PeerlyError::Storage(Storage::ChunkIndexOutOfBounds { .. }))
        ));

        assert_eq!(session.record_chunk_written(0, 32)?, Some(1));
        assert_eq!(session.record_chunk_written(1, 8)?, None);
        session.mark_verified()?;
        session.mark_completed()?;
        assert!(session.is_terminal());
        let done_view = session.to_status_view();
        assert_eq!(done_view.file_hash_hex, Some(format_blake3_hex(&[9u8; 32])));
        assert_eq!(
            done_view.destination_path,
            Some(Path::new("downloads").join("data.bin"))
        );

        // Пустой файл сразу переходит к проверке после StartTransfer.
        let mut empty =
            IncomingSession::from_offer(Uuid::new_v4(), peer, "empty.txt".into(), 0, [1u8; 32])?;
        empty.accept(Path::new("downloads"), 32)?;
        assert_eq!(empty.mark_started()?, None);
        empty.mark_verified()?;
        empty.mark_completed()?;
        assert_eq!(empty.to_status_view().stage, TransferStage::Completed);
        Ok(())
    }

    /// Проверяет правило единственной активной сессии и повторный запуск после завершения.
    #[test]
    fn active_session_allows_only_one_non_terminal_transfer()
    -> Result<(), Box<dyn std::error::Error>> {
        let peer = test_peer_id();
        let incoming =
            IncomingSession::from_offer(Uuid::new_v4(), peer, "report.pdf".into(), 100, [3u8; 32])?;
        let mut slot = Some(ActiveSession::Incoming(incoming));

        assert!(!ActiveSession::can_start_new(&slot));
        if let Some(session) = slot.as_mut() {
            session.cancel();
        }
        assert!(ActiveSession::can_start_new(&slot));
        Ok(())
    }

    /// Проверяет отклонение преждевременного `mark_completed` на отправителе, пока отданы не все чанки.
    #[test]
    fn outgoing_rejects_premature_completion_before_all_chunks_served()
    -> Result<(), Box<dyn std::error::Error>> {
        let peer = test_peer_id();
        let mut session = OutgoingSession::new_preparing(
            Uuid::new_v4(),
            peer,
            PathBuf::from("big.bin"),
            "big.bin".into(),
        );
        session.mark_offer_sent(100, [7u8; 32])?;
        session.accept_and_prepare(64)?;
        session.mark_start_acknowledged()?;
        session.record_chunk_served(0, 64)?;

        // Отдан только 1 из 2 чанков — завершение должно быть отклонено.
        assert!(matches!(
            session.mark_completed(),
            Err(PeerlyError::App(App::InvalidStateTransition {
                action: "mark_completed",
                ..
            }))
        ));
        assert_eq!(session.stage(), TransferStage::Transferring);
        Ok(())
    }

    /// Проверяет переключение статуса `Reconnecting`, выбор действия восстановления и сброс при завершении.
    #[test]
    fn sessions_track_reconnecting_stage_and_resume_action()
    -> Result<(), Box<dyn std::error::Error>> {
        let peer = test_peer_id();
        let tid = Uuid::new_v4();
        let mut out =
            OutgoingSession::new_preparing(tid, peer, PathBuf::from("a.bin"), "a.bin".into());
        assert!(!out.is_post_decision_active());
        out.mark_offer_sent(200, [1u8; 32])?;
        assert!(!out.is_post_decision_active());
        out.accept_and_prepare(128)?;
        assert!(out.is_post_decision_active());
        assert!(out.is_starting());

        out.set_reconnecting(true);
        assert_eq!(out.stage(), TransferStage::Reconnecting);
        out.set_reconnecting(false);
        assert_eq!(out.stage(), TransferStage::Starting);

        let dir = crate::test_utils::TestDir::new()?;
        let mut inc = IncomingSession::from_offer(tid, peer, "a.bin".into(), 200, [1u8; 32])?;
        assert!(!inc.is_post_decision_active());
        inc.accept(&dir.path, 128)?;
        assert!(inc.is_post_decision_active());
        assert_eq!(inc.resume_action(), None);
        assert_eq!(inc.mark_started()?, Some(0));
        assert_eq!(
            inc.resume_action(),
            Some(IncomingResumeAction::RequestChunk {
                file_index: 0,
                chunk_index: 0
            })
        );

        inc.record_chunk_written(0, 128)?;
        inc.set_reconnecting(true);
        assert_eq!(inc.stage(), TransferStage::Reconnecting);
        assert_eq!(
            inc.resume_action(),
            Some(IncomingResumeAction::RequestChunk {
                file_index: 0,
                chunk_index: 1
            })
        );

        inc.mark_cancelled();
        assert!(!inc.is_reconnecting());
        assert_eq!(inc.stage(), TransferStage::Cancelled);
        Ok(())
    }

    /// Проверяет проверки манифеста `IncomingSession::from_batch_offer`, `accept_with_resume` и `mark_file_completed`.
    #[test]
    fn incoming_batch_session_validates_entries_and_advances_resume()
    -> Result<(), Box<dyn std::error::Error>> {
        let peer = test_peer_id();
        let tid = Uuid::new_v4();
        let h = [0xAAu8; 32];

        let too_many_entries: Vec<OfferEntry> = (0..=crate::storage::manifest::MAX_BATCH_FILES)
            .map(|i| OfferEntry {
                file_size: 1,
                file_hash: h,
                relative_path: format!("f_{i}.bin"),
            })
            .collect();
        assert!(matches!(
            IncomingSession::from_batch_offer(
                tid,
                peer,
                "pack".into(),
                too_many_entries.len() as u64,
                h,
                too_many_entries,
            ),
            Err(PeerlyError::Storage(Storage::TooManyFiles { .. }))
        ));

        let dup_entries = vec![
            OfferEntry {
                file_size: 4,
                file_hash: h,
                relative_path: "sub/a.bin".into(),
            },
            OfferEntry {
                file_size: 4,
                file_hash: h,
                relative_path: "sub/a.bin".into(),
            },
        ];
        assert!(matches!(
            IncomingSession::from_batch_offer(tid, peer, "sub".into(), 8, h, dup_entries),
            Err(PeerlyError::Storage(Storage::DuplicateRelativePath { .. }))
        ));

        let mismatch_size = vec![OfferEntry {
            file_size: 5,
            file_hash: h,
            relative_path: "a.bin".into(),
        }];
        assert!(matches!(
            IncomingSession::from_batch_offer(tid, peer, "a.bin".into(), 99, h, mismatch_size),
            Err(PeerlyError::Storage(Storage::FileSizeMismatch { .. }))
        ));

        let dir = crate::test_utils::TestDir::new()?;
        let entries = vec![
            OfferEntry {
                file_size: 4,
                file_hash: h,
                relative_path: "pack/done.bin".into(),
            },
            OfferEntry {
                file_size: 8,
                file_hash: h,
                relative_path: "pack/partial.bin".into(),
            },
            OfferEntry {
                file_size: 4,
                file_hash: h,
                relative_path: "pack/tail.bin".into(),
            },
        ];
        let mut inc = IncomingSession::from_batch_offer(tid, peer, "pack".into(), 16, h, entries)?;
        inc.accept_with_resume(
            &dir.path,
            4,
            &[
                FileResumeState::SkipVerified,
                FileResumeState::Partial {
                    completed_chunks: 1,
                },
                FileResumeState::Fresh,
            ],
        )?;
        assert_eq!(inc.resume_counters(), (1, 1));
        assert_eq!(
            inc.start_batch()?,
            IncomingStep::RequestChunk {
                file_index: 1,
                chunk_index: 1
            }
        );
        assert_eq!(
            inc.record_chunk_written_in_file(1, 1, 4)?,
            IncomingStep::FinalizeFile { file_index: 1 }
        );
        let next = inc.mark_file_completed(1)?;
        assert!(matches!(
            next,
            Some(NextIncomingFile {
                file_index: 2,
                truncate: true,
                ..
            })
        ));
        assert_eq!(
            inc.record_chunk_written_in_file(2, 0, 4)?,
            IncomingStep::FinalizeFile { file_index: 2 }
        );
        assert!(inc.mark_file_completed(2)?.is_none());
        Ok(())
    }

    /// Проверяет, что повторный запрос пропущенного (`SkipVerified`) или уже докачанного (`Partial`)
    /// чанка не увеличивает счётчики `OutgoingSession` и не позволяет пройти `mark_completed()` досрочно.
    #[test]
    fn outgoing_resume_ignores_already_accounted_chunks() -> Result<(), Box<dyn std::error::Error>>
    {
        let peer = PeerId::random();
        let mut out = OutgoingSession::new_preparing(
            Uuid::new_v4(),
            peer,
            PathBuf::from("done.bin"),
            "pack".into(),
        );
        let batch = PreparedBatch {
            root_label: "pack".into(),
            total_bytes: 12,
            batch_hash: [0x33; 32],
            entries: vec![
                crate::storage::manifest::PreparedSourceEntry {
                    file_size: 4,
                    file_hash: [0x11; 32],
                    source_path: PathBuf::from("done.bin"),
                    relative_path: "pack/done.bin".into(),
                },
                crate::storage::manifest::PreparedSourceEntry {
                    file_size: 8,
                    file_hash: [0x22; 32],
                    source_path: PathBuf::from("partial.bin"),
                    relative_path: "pack/partial.bin".into(),
                },
            ],
        };
        out.mark_batch_offer_sent(batch)?;
        out.accept_and_prepare_with_resume(4, &[RESUME_STATE_SKIPPED, 1])?;
        assert_eq!(out.chunks_sent, 2);
        assert_eq!(out.total_chunks, 3);

        // Повторный запрос пропущенного и уже принятого чанка не должен двигать прогресс.
        out.record_chunk_served_in_file(0, 0, 4)?;
        out.record_chunk_served_in_file(1, 0, 4)?;
        assert_eq!(out.chunks_sent, 2);
        assert!(out.mark_completed().is_err());

        // Только реальный оставшийся чанк завершает сессию.
        out.record_chunk_served_in_file(1, 1, 4)?;
        assert_eq!(out.chunks_sent, 3);
        out.mark_completed()?;
        Ok(())
    }
}
