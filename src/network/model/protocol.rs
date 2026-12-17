//! Сетевые DTO-сообщения протокола прямой передачи файлов `/peerly/transfer/1`.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Версия прикладного протокола передачи (не зависит от версии приложения в Cargo.toml).
pub const PROTOCOL_VERSION: &str = "1";

/// Идентификатор потокового протокола libp2p request-response.
pub const TRANSFER_PROTOCOL: &str = "/peerly/transfer/1";

/// Максимальный размер входящего CBOR-запроса (2 MiB, вмещает крупные пакеты файлов).
pub const MAX_REQUEST_SIZE: u64 = 2 * 1024 * 1024;

/// Максимальный размер CBOR-ответа (2 MiB, покрывает чанк до 1 MiB с запасом).
pub const MAX_RESPONSE_SIZE: u64 = 2 * 1024 * 1024;

/// Описатель одного файла внутри пакетного предложения.
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct OfferEntry {
    /// Размер файла в байтах.
    pub file_size: u64,
    /// BLAKE3-хэш файла.
    pub file_hash: [u8; 32],
    /// Относительный POSIX-путь без ведущих и конечных слэшей (`"file.txt"` или `"dir/sub/file.txt"`).
    pub relative_path: String,
}

/// Запрос с предложением обменяться одним или несколькими файлами (включая папки).
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct FileOfferRequest {
    /// Версия прикладного протокола передачи (`PROTOCOL_VERSION`).
    pub protocol_version: String,
    /// Максимальный размер одного чанка отправителя (в байтах).
    pub max_chunk_size: u64,
    /// BLAKE3-хэш файла (или общий хэш манифеста для пакета файлов).
    pub file_hash: [u8; 32],
    /// Уникальный идентификатор передачи.
    pub transfer_id: Uuid,
    /// Отображаемое имя файла или корневого каталога/пакета.
    pub file_name: String,
    /// Суммарный размер всех предлагаемых файлов в байтах.
    pub file_size: u64,
    /// Список файлов пакета (для одиночного файла — 1 элемент).
    #[serde(default)]
    pub entries: Vec<OfferEntry>,
}

/// Маркер в `Accept::resume_chunks`, означающий полностью проверенный и пропущенный файл.
pub const RESUME_STATE_SKIPPED: u64 = u64::MAX;

/// Ответ на предложение обмена конкретным файлом.
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub enum FileOfferResponse {
    /// Принимает предложение и фиксирует согласованный размер чанка и карту докачки.
    Accept {
        /// Версия прикладного протокола передачи.
        protocol_version: String,
        /// Идентификатор передачи для сверки.
        transfer_id: Uuid,
        /// Итоговый согласованный размер чанка (1 <= chunk_size <= min(offered, local_max)).
        chunk_size: u64,
        /// Прогресс по каждому файлу: `0` — заново, `N` — докачать с чанка `N`, `u64::MAX` — пропущен.
        #[serde(default)]
        resume_chunks: Vec<u64>,
    },
    /// Отклоняет предложение.
    Reject {
        /// Причина отказа.
        reason: String,
    },
}

/// Запрос конкретного чанка принятой передачи.
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct ChunkRequest {
    /// Индекс запрашиваемого чанка внутри файла.
    pub chunk_index: u64,
    /// Идентификатор передачи.
    pub transfer_id: Uuid,
    /// Индекс файла внутри согласованного манифеста (`0` для одиночного файла).
    #[serde(default)]
    pub file_index: u32,
}

/// Ответ с данными и хэшем запрошенного чанка.
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub struct ChunkResponse {
    /// Индекс чанка внутри файла.
    pub chunk_index: u64,
    /// BLAKE3-хэш данных именно этого чанка.
    pub chunk_hash: [u8; 32],
    /// Идентификатор передачи.
    pub transfer_id: Uuid,
    /// Индекс файла внутри согласованного манифеста.
    #[serde(default)]
    pub file_index: u32,
    /// Полезная нагрузка чанка.
    pub data: Vec<u8>,
}

/// Все типы исходящих/входящих запросов протокола `/peerly/transfer/1`.
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// Предложить файл получателю.
    OfferFile(FileOfferRequest),
    /// Подтвердить, что отправитель сохранил согласованные параметры и готов отдавать чанки.
    StartTransfer { transfer_id: Uuid },
    /// Запросить конкретный чанк у отправителя.
    GetChunk(ChunkRequest),
    /// Подтвердить отправителю успешную проверку и публикацию файла на получателе.
    Complete { transfer_id: Uuid },
    /// Уведомить удалённую сторону об отмене передачи.
    Cancel { transfer_id: Uuid, reason: String },
}

/// Все типы ответов протокола `/peerly/transfer/1`.
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub enum Response {
    /// Решение получателя на `Request::OfferFile`.
    OfferDecision(FileOfferResponse),
    /// Подтверждение обработки служебного запроса (`StartTransfer`, `Complete`, `Cancel`).
    Ack { transfer_id: Uuid },
    /// Данные запрошенного чанка на `Request::GetChunk`.
    Chunk(ChunkResponse),
    /// Прикладной отказ на любой запрос.
    Error { reason: String },
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::io::Cursor;
    use libp2p::StreamProtocol;
    use libp2p::request_response::{Codec, cbor};

    /// Проверяет CBOR-сериализацию и десериализацию всех вариантов `Request` и `Response` через кодек libp2p.
    #[tokio::test]
    async fn cbor_roundtrip_for_all_protocol_messages() -> Result<(), Box<dyn std::error::Error>> {
        let protocol = StreamProtocol::new(TRANSFER_PROTOCOL);
        let mut codec = cbor::codec::Codec::<Request, Response>::default()
            .set_request_size_maximum(MAX_REQUEST_SIZE)
            .set_response_size_maximum(MAX_RESPONSE_SIZE);
        let transfer_id = Uuid::new_v4();

        let requests = vec![
            Request::OfferFile(FileOfferRequest {
                protocol_version: PROTOCOL_VERSION.into(),
                max_chunk_size: 262_144,
                file_hash: [0xAB; 32],
                transfer_id,
                file_name: "archive.zip".into(),
                file_size: 1_048_576,
                entries: vec![OfferEntry {
                    file_size: 1_048_576,
                    file_hash: [0xAB; 32],
                    relative_path: "archive.zip".into(),
                }],
            }),
            Request::StartTransfer { transfer_id },
            Request::GetChunk(ChunkRequest {
                transfer_id,
                file_index: 2,
                chunk_index: 3,
            }),
            Request::Complete { transfer_id },
            Request::Cancel {
                transfer_id,
                reason: "cancelled by user".into(),
            },
        ];

        for req in requests {
            let mut buf = Vec::new();
            codec
                .write_request(&protocol, &mut buf, req.clone())
                .await?;
            let decoded = codec
                .read_request(&protocol, &mut Cursor::new(&buf))
                .await?;
            assert_eq!(req, decoded);
        }

        let responses = vec![
            Response::OfferDecision(FileOfferResponse::Accept {
                protocol_version: PROTOCOL_VERSION.into(),
                transfer_id,
                chunk_size: 262_144,
                resume_chunks: vec![0, RESUME_STATE_SKIPPED],
            }),
            Response::OfferDecision(FileOfferResponse::Reject {
                reason: "declined".into(),
            }),
            Response::Ack { transfer_id },
            Response::Chunk(ChunkResponse {
                transfer_id,
                chunk_hash: [0xCD; 32],
                file_index: 2,
                chunk_index: 3,
                data: vec![1, 2, 3, 4],
            }),
            Response::Error {
                reason: "unknown transfer".into(),
            },
        ];

        for resp in responses {
            let mut buf = Vec::new();
            codec
                .write_response(&protocol, &mut buf, resp.clone())
                .await?;
            let decoded = codec
                .read_response(&protocol, &mut Cursor::new(&buf))
                .await?;
            assert_eq!(resp, decoded);
        }

        Ok(())
    }
}
