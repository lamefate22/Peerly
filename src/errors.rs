//! Типизированная иерархия ошибок приложения Peerly с сохранением контекста.

use std::io;
use std::path::PathBuf;
use thiserror::Error;

/// Ошибки уровня приложения, команд и загрузки ресурсов интерфейса.
#[derive(Debug, Error)]
pub enum App {
    #[error("Failed to resolve platform config directory.")]
    NoConfigDir {
        #[source]
        source: std::io::Error,
    },
    #[error("Application command channel is closed.")]
    ChannelClosed,
    #[error("Application command queue is full.")]
    CommandQueueFull,
    #[error("Invalid direct peer address {address}: {reason}.")]
    InvalidPeerAddress { address: String, reason: String },
    #[error("Invalid transfer state transition from {from} on {action}.")]
    InvalidStateTransition {
        from: &'static str,
        action: &'static str,
    },
    #[error("Failed to initialize tokio runtime: {source}.")]
    RuntimeInit {
        #[source]
        source: std::io::Error,
    },
    #[error("Invalid theme file {}: {reason}.", .path.display())]
    InvalidTheme { path: PathBuf, reason: String },
    #[error("Invalid locale file {}: {reason}.", .path.display())]
    InvalidLocale { path: PathBuf, reason: String },
}

/// Ошибки подсистемы логирования.
#[derive(Debug, Error)]
pub enum Log {
    #[error("Failed to create log appender in {}: {source}.", .path.display())]
    CreateAppender {
        path: PathBuf,
        #[source]
        source: tracing_appender::rolling::InitError,
    },
    #[error("Failed to register global tracing subscriber: {0}.")]
    InitSubscriber(#[from] tracing_subscriber::util::TryInitError),
}

/// Ошибки криптографической идентичности узла.
#[derive(Debug, Error)]
pub enum Crypto {
    #[error("Failed to decode identity {}: {source}.", .path.display())]
    DecodeIdentity {
        path: PathBuf,
        #[source]
        source: libp2p::identity::DecodingError,
    },
    #[error("Failed to encode identity: {0}.")]
    EncodeIdentity(#[source] libp2p::identity::DecodingError),
}

/// Ошибки валидации чанков, целостности и публикации файлов.
#[derive(Debug, Error)]
pub enum Storage {
    #[error("Invalid chunk size {chunk_size} bytes.")]
    InvalidChunkSize { chunk_size: u64 },
    #[error("Chunk offset overflow for index {chunk_index} with chunk size {chunk_size}.")]
    OffsetOverflow { chunk_index: u64, chunk_size: u64 },
    #[error("Chunk index {index} is out of bounds (total chunks: {total_chunks}).")]
    ChunkIndexOutOfBounds { index: u64, total_chunks: u64 },
    #[error(
        "Unexpected EOF while reading chunk {chunk_index} from {}: expected {expected} bytes, got {actual}.",
        .path.display()
    )]
    UnexpectedEof {
        path: PathBuf,
        chunk_index: u64,
        expected: usize,
        actual: usize,
    },
    #[error("Chunk {chunk_index} length mismatch: expected {expected} bytes, got {actual}.")]
    ChunkSizeMismatch {
        chunk_index: u64,
        expected: usize,
        actual: usize,
    },
    #[error(
        "File size mismatch for {}: expected {expected} bytes, got {actual}.",
        .path.display()
    )]
    FileSizeMismatch {
        path: PathBuf,
        expected: u64,
        actual: u64,
    },
    #[error("File hash mismatch - {}.", .path.display())]
    HashMismatch { path: PathBuf },
    #[error("Destination file already exists: {}.", .path.display())]
    DestinationExists { path: PathBuf },
    #[error("Invalid incoming file name: {name:?}.")]
    InvalidFileName { name: String },
    #[error("Invalid relative file path: {path:?}.")]
    InvalidRelativePath { path: String },
    #[error("Duplicate relative path in batch: {path:?}.")]
    DuplicateRelativePath { path: String },
    #[error("Transfer selection contains no regular files.")]
    EmptyTransferSelection,
    #[error("Transfer batch exceeds maximum allowed entries ({count}).")]
    TooManyFiles { count: usize },
    #[error("Batch file index {index} is out of bounds (total files: {total_files}).")]
    FileIndexOutOfBounds { index: u32, total_files: usize },
    #[error("Total transfer size overflow while adding {file_size} bytes.")]
    TotalSizeOverflow { file_size: u64 },
}

/// Ошибки сборки и работы сетевого стека `libp2p`.
#[derive(Debug, Error)]
pub enum Network {
    #[error("Failed to build transport: {0}.")]
    BuildTransport(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("Failed to build swarm: {0}.")]
    BuildSwarm(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("Failed to start listening: {0}")]
    Listen(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("Failed to dial peer: {0}")]
    Dial(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Ошибки операций файловой системы с сохранением пути и первопричины.
#[derive(Debug, Error)]
pub enum FileSystem {
    #[error("Failed to seek file in {}: {source}.", .path.display())]
    Seek {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("Failed to read file in {}: {source}.", .path.display())]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("Failed to write file in {}: {source}.", .path.display())]
    Write {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("Failed to rename file in {}: {source}.", .path.display())]
    Rename {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("Failed to read metadata of {}: {source}.", .path.display())]
    Metadata {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("Failed to remove file {}: {source}.", .path.display())]
    Remove {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("Failed to create directory {}: {source}.", .path.display())]
    CreateDirectory {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// Корневой тип ошибки, объединяющий ошибки всех слоёв Peerly.
#[derive(Debug, Error)]
pub enum PeerlyError {
    #[error(transparent)]
    App(#[from] App),
    #[error(transparent)]
    Log(#[from] Log),
    #[error(transparent)]
    Crypto(#[from] Crypto),
    #[error(transparent)]
    Storage(#[from] Storage),
    #[error(transparent)]
    Network(#[from] Network),
    #[error(transparent)]
    FileSystem(#[from] FileSystem),
    #[error(transparent)]
    Config(#[from] crate::core::toml::config::ConfigError),
}
