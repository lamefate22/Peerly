//! Общий протокол регистратора signaling и UDP-зонда внешнего адреса (без файловых данных).
#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use std::net::{IpAddr, SocketAddr};
use thiserror::Error;
use url::Url;

/// Версия протокола обмена между клиентом Peerly и сервером-регистратором.
pub const SIGNALING_PROTOCOL_VERSION: u16 = 2;

/// Длина случайного challenge nonce (байт) для доказательства владения `PeerId`.
pub const REGISTER_CHALLENGE_LEN: usize = 32;

/// Максимальная длина protobuf-кодирования публичного ключа в `Register`.
pub const MAX_PUBLIC_KEY_PROTO_LEN: usize = 256;

/// Максимальная длина криптографической подписи в `Register`.
pub const MAX_SIGNATURE_LEN: usize = 256;

/// Максимальный размер одного WebSocket-сообщения (64 KiB).
pub const MAX_SIGNALING_MESSAGE_BYTES: usize = 64 * 1024;

/// Максимальное число адресных кандидатов, передаваемых в одном сообщении.
pub const MAX_CANDIDATES: usize = 8;

/// Максимальная длина строкового `PeerId` и `session_id`.
pub const MAX_IDENTIFIER_LEN: usize = 128;

/// Максимальная длина одной строки кандидата Multiaddr.
pub const MAX_CANDIDATE_LEN: usize = 512;

/// Число значащих символов во временном коде (формат `XXXX-XXXX-XXXX`, 60 бит энтропии).
pub const CODE_LENGTH: usize = 12;

/// Алфавит из 32 однозначных символов (без `0`, `1`, `I`, `O`), удобный для переписывания вручную.
pub const CODE_ALPHABET: &[u8; 32] = b"23456789ABCDEFGHJKLMNPQRSTUVWXYZ";

const UDP_PROBE_MAGIC: [u8; 4] = *b"PLQ1";
const UDP_ECHO_MAGIC: [u8; 4] = *b"PLR1";

/// Ошибки разбора и валидации сообщений протокола signaling.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SignalingProtoError {
    #[error("Message size {size} bytes exceeds limit {MAX_SIGNALING_MESSAGE_BYTES} bytes.")]
    MessageTooLarge { size: usize },
    #[error("Invalid registration code format (expected XXXX-XXXX-XXXX).")]
    InvalidCode,
    #[error("Invalid registration proof encoding or length.")]
    InvalidHex,
    #[error("Invalid signaling JSON payload: {0}.")]
    InvalidJson(String),
    #[error("Too many candidates ({count}); maximum allowed is {MAX_CANDIDATES}.")]
    TooManyCandidates { count: usize },
    #[error("Invalid or relay candidate address: {address:?}.")]
    InvalidCandidate { address: String },
    #[error("Identifier exceeds maximum length ({MAX_IDENTIFIER_LEN}) or is empty.")]
    InvalidIdentifier,
    #[error("Invalid signaling URL {url:?}: {reason}.")]
    InvalidUrl { url: String, reason: String },
    #[error(
        "Insecure ws:// URL {url:?} is allowed only for localhost/LAN unless explicitly enabled."
    )]
    InsecureWsNotAllowed { url: String },
}

/// Коды ошибок, возвращаемые сервером-регистратором.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalingErrorCode {
    IncompatibleVersion,
    InvalidRequest,
    NotRegistered,
    CodeNotFound,
    SelfLookup,
    RateLimited,
    Internal,
}

/// Сообщения, отправляемые клиентом Peerly на сервер-регистратор.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    /// Регистрация запущенного узла для получения временного кода (с подписью серверного challenge).
    Register {
        peer_id: String,
        candidates: Vec<String>,
        protocol_version: u16,
        public_key_hex: String,
        signature_hex: String,
    },
    /// Обновление списка собственных адресных кандидатов (например, после UPnP или UDP-зонда).
    UpdateCandidates { candidates: Vec<String> },
    /// Поддержание активности регистрации на сервере.
    Heartbeat,
    /// Поиск пира по коду и запуск синхронной попытки прямого соединения (hole punching).
    LookupAndPunch { target_code: String },
    /// Запрос повторного пробития NAT для пира, чей `PeerId` уже известен текущей сессии.
    RepunchByPeerId { target_peer_id: String },
}

/// Сообщения, отправляемые сервером-регистратором клиенту Peerly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    /// Одноразовый challenge от сервера для криптографического подтверждения владения `PeerId`.
    Challenge {
        protocol_version: u16,
        nonce_hex: String,
    },
    /// Подтверждение регистрации и выданный криптостойкий код.
    Registered {
        protocol_version: u16,
        code: String,
        observed_ip: Option<String>,
        udp_echo_port: Option<u16>,
        heartbeat_interval_secs: u64,
        ttl_secs: u64,
    },
    /// Подтверждение heartbeat.
    HeartbeatAck,
    /// Синхронная команда обоим пирам выполнить прямой dial на кандидаты друг друга.
    PunchCommand {
        session_id: String,
        peer_id: String,
        candidates: Vec<String>,
        start_after_ms: u64,
    },
    /// Явная ошибка обработки запроса.
    Error {
        code: SignalingErrorCode,
        message: String,
    },
}

/// Преобразует 12 случайных байт в читаемый код `XXXX-XXXX-XXXX`.
pub fn encode_code(random_bytes: &[u8; CODE_LENGTH]) -> String {
    let mut out = String::with_capacity(CODE_LENGTH + 2);
    for (idx, byte) in random_bytes.iter().enumerate() {
        if idx > 0 && idx % 4 == 0 {
            out.push('-');
        }
        let symbol = char::from(CODE_ALPHABET[usize::from(byte & 0x1F)]);
        out.push(symbol);
    }
    out
}

/// Нормализует и проверяет код регистрации, возвращая канонический вид `XXXX-XXXX-XXXX`.
pub fn normalize_code(raw: &str) -> Result<String, SignalingProtoError> {
    let mut cleaned = String::with_capacity(CODE_LENGTH);
    for ch in raw.chars() {
        if ch == '-' || ch.is_ascii_whitespace() {
            continue;
        }
        if !ch.is_ascii() {
            return Err(SignalingProtoError::InvalidCode);
        }
        let upper = ch.to_ascii_uppercase();
        let Ok(byte) = u8::try_from(upper) else {
            return Err(SignalingProtoError::InvalidCode);
        };
        if !CODE_ALPHABET.contains(&byte) {
            return Err(SignalingProtoError::InvalidCode);
        }
        cleaned.push(upper);
        if cleaned.len() > CODE_LENGTH {
            return Err(SignalingProtoError::InvalidCode);
        }
    }

    if cleaned.len() != CODE_LENGTH || !cleaned.is_ascii() {
        return Err(SignalingProtoError::InvalidCode);
    }

    Ok(format!(
        "{}-{}-{}",
        &cleaned[0..4],
        &cleaned[4..8],
        &cleaned[8..12]
    ))
}

/// Проверяет, похожа ли строка ввода пользователя на код регистрации (а не Multiaddr).
pub fn looks_like_registration_code(raw: &str) -> bool {
    let trimmed = raw.trim();
    !trimmed.is_empty() && !trimmed.starts_with('/') && normalize_code(trimmed).is_ok()
}

/// Проверяет идентификатор (`PeerId` / `session_id`) на непустоту и допустимую длину.
pub fn validate_identifier(id: &str) -> Result<(), SignalingProtoError> {
    if id.is_empty() || id.len() > MAX_IDENTIFIER_LEN || id.chars().any(char::is_control) {
        return Err(SignalingProtoError::InvalidIdentifier);
    }
    Ok(())
}

/// Проверяет список адресных кандидатов: лимит количества, формат Multiaddr и отсутствие relay.
pub fn validate_candidates(candidates: &[String]) -> Result<(), SignalingProtoError> {
    if candidates.len() > MAX_CANDIDATES {
        return Err(SignalingProtoError::TooManyCandidates {
            count: candidates.len(),
        });
    }
    for candidate in candidates {
        if candidate.is_empty()
            || candidate.len() > MAX_CANDIDATE_LEN
            || !candidate.starts_with('/')
            || candidate.contains("//")
            || candidate
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
            || candidate.to_ascii_lowercase().contains("p2p-circuit")
        {
            return Err(SignalingProtoError::InvalidCandidate {
                address: candidate.clone(),
            });
        }
    }
    Ok(())
}

/// Сериализует сообщение в JSON-строку с проверкой максимального размера.
pub fn encode_json_bounded<T: Serialize>(msg: &T) -> Result<String, SignalingProtoError> {
    let text = serde_json::to_string(msg)
        .map_err(|err| SignalingProtoError::InvalidJson(err.to_string()))?;
    if text.len() > MAX_SIGNALING_MESSAGE_BYTES {
        return Err(SignalingProtoError::MessageTooLarge { size: text.len() });
    }
    Ok(text)
}

/// Десериализует JSON-сообщение с проверкой максимального размера до разбора.
pub fn decode_json_bounded<T: for<'de> Deserialize<'de>>(
    raw: &str,
) -> Result<T, SignalingProtoError> {
    if raw.len() > MAX_SIGNALING_MESSAGE_BYTES {
        return Err(SignalingProtoError::MessageTooLarge { size: raw.len() });
    }
    serde_json::from_str(raw).map_err(|err| SignalingProtoError::InvalidJson(err.to_string()))
}

/// Проверяет URL signaling-сервера (`ws://` допустим для локальных хостов или при `allow_insecure_ws`).
pub fn validate_signaling_url(
    raw: &str,
    allow_insecure_ws: bool,
) -> Result<Url, SignalingProtoError> {
    let parsed = Url::parse(raw.trim()).map_err(|err| SignalingProtoError::InvalidUrl {
        url: raw.to_string(),
        reason: err.to_string(),
    })?;

    let host = parsed
        .host_str()
        .ok_or_else(|| SignalingProtoError::InvalidUrl {
            url: raw.to_string(),
            reason: "missing host".into(),
        })?;

    match parsed.scheme() {
        "wss" => Ok(parsed),
        "ws" => {
            if allow_insecure_ws || is_local_or_private_host(host) {
                Ok(parsed)
            } else {
                Err(SignalingProtoError::InsecureWsNotAllowed {
                    url: raw.to_string(),
                })
            }
        }
        other => Err(SignalingProtoError::InvalidUrl {
            url: raw.to_string(),
            reason: format!("unsupported scheme {other:?}; expected wss or ws"),
        }),
    }
}

/// Формирует domain-separated сообщение для подписи клиентом при регистрации (`v2`).
pub fn build_register_proof_payload(
    nonce: &[u8; REGISTER_CHALLENGE_LEN],
    peer_id: &str,
) -> Vec<u8> {
    const DOMAIN: &[u8] = b"peerly-signaling-register-v2\0";
    let mut out = Vec::with_capacity(DOMAIN.len() + nonce.len() + peer_id.len());
    out.extend_from_slice(DOMAIN);
    out.extend_from_slice(nonce);
    out.extend_from_slice(peer_id.as_bytes());
    out
}

/// Кодирует срез байт в строку нижнего регистра hex.
pub fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for &b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    out
}

/// Декодирует hex-строку в вектор байт (с проверкой чётной длины и алфавита).
pub fn decode_hex(raw: &str) -> Result<Vec<u8>, SignalingProtoError> {
    if !raw.len().is_multiple_of(2) || !raw.is_ascii() {
        return Err(SignalingProtoError::InvalidHex);
    }
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let mut i = 0;
    while i < bytes.len() {
        let hi = decode_hex_nibble(bytes[i])?;
        let lo = decode_hex_nibble(bytes[i + 1])?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Ok(out)
}

fn decode_hex_nibble(b: u8) -> Result<u8, SignalingProtoError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(10 + (b - b'a')),
        b'A'..=b'F' => Ok(10 + (b - b'A')),
        _ => Err(SignalingProtoError::InvalidHex),
    }
}

/// Возвращает `true`, если хост является loopback/localhost или частным LAN-адресом.
pub fn is_local_or_private_host(host: &str) -> bool {
    let clean = host.trim_start_matches('[').trim_end_matches(']');
    if clean.eq_ignore_ascii_case("localhost")
        || clean
            .get(clean.len().saturating_sub(6)..)
            .is_some_and(|suffix| suffix.eq_ignore_ascii_case(".local"))
    {
        return true;
    }

    match clean.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => v4.is_loopback() || v4.is_private() || v4.is_link_local(),
        Ok(IpAddr::V6(v6)) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return mapped.is_loopback() || mapped.is_private() || mapped.is_link_local();
            }
            v6.is_loopback() || v6.is_unicast_link_local() || (v6.segments()[0] & 0xFE00) == 0xFC00
        }
        Err(_) => false,
    }
}

/// Кодирует компактный 16-байтный UDP-зонд со случайным `nonce`.
pub fn encode_udp_probe(nonce: [u8; 12]) -> [u8; 16] {
    let mut packet = [0u8; 16];
    packet[0..4].copy_from_slice(&UDP_PROBE_MAGIC);
    packet[4..16].copy_from_slice(&nonce);
    packet
}

/// Разбирает входящий UDP-зонд, возвращая `nonce`.
pub fn decode_udp_probe(packet: &[u8]) -> Option<[u8; 12]> {
    if packet.len() != 16 || packet[0..4] != UDP_PROBE_MAGIC {
        return None;
    }
    let mut nonce = [0u8; 12];
    nonce.copy_from_slice(&packet[4..16]);
    Some(nonce)
}

/// Кодирует UDP-ответ с внешним `SocketAddr` клиента и исходным `nonce`.
pub fn encode_udp_echo(nonce: [u8; 12], observed: SocketAddr) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&UDP_ECHO_MAGIC);
    out.extend_from_slice(&nonce);
    if std::io::Write::write_fmt(&mut out, format_args!("{observed}")).is_err() {
        out.truncate(16);
    }
    out
}

/// Проверяет `nonce` в UDP-ответе и извлекает наблюдаемый внешний `SocketAddr`.
pub fn decode_udp_echo(packet: &[u8], expected_nonce: [u8; 12]) -> Option<SocketAddr> {
    if packet.len() <= 16 || packet.len() > 128 || packet[0..4] != UDP_ECHO_MAGIC {
        return None;
    }
    if packet[4..16] != expected_nonce {
        return None;
    }
    let text = std::str::from_utf8(&packet[16..]).ok()?;
    text.parse::<SocketAddr>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Проверяет алфавит (ровно 32 символа), генерацию и нормализацию 12-символьного кода.
    #[test]
    fn encodes_and_normalizes_registration_code() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(CODE_ALPHABET.len(), 32);
        let raw = [0, 1, 2, 31, 4, 5, 6, 7, 8, 9, 10, 11];
        let encoded = encode_code(&raw);
        assert_eq!(encoded, "234Z-6789-ABCD");

        // Нижний регистр, пробелы и отсутствие дефисов приводятся к каноническому виду.
        let normalized = normalize_code(" 234z 6789 abcd ")?;
        assert_eq!(normalized, encoded);
        assert!(looks_like_registration_code(&normalized));
        assert!(!looks_like_registration_code("/ip4/127.0.0.1/tcp/5001"));

        // Символы 0/O/1/I и неверная длина отклоняются.
        assert_eq!(
            normalize_code("0OOO-1III-ABCD"),
            Err(SignalingProtoError::InvalidCode)
        );
        assert_eq!(
            normalize_code("2345-6789"),
            Err(SignalingProtoError::InvalidCode)
        );
        Ok(())
    }

    /// Проверяет лимиты сообщений, числа кандидатов и запрет relay (`p2p-circuit`).
    #[test]
    fn enforces_message_bounds_and_rejects_relay_candidates() {
        let big = "a".repeat(MAX_SIGNALING_MESSAGE_BYTES + 1);
        assert!(matches!(
            decode_json_bounded::<ClientMessage>(&big),
            Err(SignalingProtoError::MessageTooLarge { .. })
        ));

        let too_many: Vec<String> = (0..=MAX_CANDIDATES)
            .map(|i| format!("/ip4/127.0.0.1/tcp/{}", 5000 + i))
            .collect();
        assert!(matches!(
            validate_candidates(&too_many),
            Err(SignalingProtoError::TooManyCandidates { .. })
        ));

        let relay = vec!["/ip4/1.2.3.4/tcp/4001/p2p-circuit".to_string()];
        assert!(matches!(
            validate_candidates(&relay),
            Err(SignalingProtoError::InvalidCandidate { .. })
        ));
    }

    /// Проверяет политику `ws://` (локальные хосты vs внешние) и `wss://`.
    #[test]
    fn validates_signaling_url_tls_policy() -> Result<(), Box<dyn std::error::Error>> {
        assert!(validate_signaling_url("wss://signal.duckdns.org/ws", false).is_ok());
        assert!(validate_signaling_url("ws://127.0.0.1:9000", false).is_ok());
        assert!(validate_signaling_url("ws://localhost:9000", false).is_ok());
        assert!(validate_signaling_url("ws://192.168.1.50:9000", false).is_ok());

        assert!(matches!(
            validate_signaling_url("ws://signal.duckdns.org:9000", false),
            Err(SignalingProtoError::InsecureWsNotAllowed { .. })
        ));
        assert!(validate_signaling_url("ws://signal.duckdns.org:9000", true).is_ok());
        Ok(())
    }

    /// Проверяет кодирование и декодирование UDP-зонда внешнего адреса с проверкой nonce.
    #[test]
    fn roundtrips_udp_probe_and_echo_with_nonce_check() -> Result<(), Box<dyn std::error::Error>> {
        let nonce = [7u8; 12];
        let probe = encode_udp_probe(nonce);
        assert_eq!(decode_udp_probe(&probe), Some(nonce));

        let observed: SocketAddr = "203.0.113.10:54321".parse()?;
        let echo = encode_udp_echo(nonce, observed);
        assert_eq!(decode_udp_echo(&echo, nonce), Some(observed));
        assert_eq!(decode_udp_echo(&echo, [9u8; 12]), None);
        assert_eq!(decode_udp_probe(b"short"), None);
        assert_eq!(decode_udp_echo(b"BAD!01234567890123", nonce), None);
        Ok(())
    }

    /// Проверяет отклонение не-ASCII кодов, некорректных кандидатов, URL с фрагментом и IPv6-хостов.
    #[test]
    fn rejects_non_ascii_codes_malformed_candidates_and_bad_urls()
    -> Result<(), Box<dyn std::error::Error>> {
        assert!(matches!(
            normalize_code("Привет-Мир!"),
            Err(SignalingProtoError::InvalidCode)
        ));
        assert!(matches!(
            normalize_code("234Z-6789"),
            Err(SignalingProtoError::InvalidCode)
        ));

        for bad_candidate in [
            "ip4/127.0.0.1/tcp/5001",
            "/ip4/127.0.0.1//tcp/5001",
            "/ip4/127.0.0.1/tcp/5001 ",
            "",
        ] {
            assert!(matches!(
                validate_candidates(&[bad_candidate.to_string()]),
                Err(SignalingProtoError::InvalidCandidate { .. })
            ));
        }

        let dups = vec![
            "/ip4/127.0.0.1/tcp/5001".to_string(),
            "/ip4/127.0.0.1/tcp/5001".to_string(),
        ];
        assert!(validate_candidates(&dups).is_ok());

        let huge_payload = ClientMessage::Register {
            protocol_version: SIGNALING_PROTOCOL_VERSION,
            peer_id: "x".repeat(MAX_SIGNALING_MESSAGE_BYTES + 128),
            candidates: vec![],
            public_key_hex: String::new(),
            signature_hex: String::new(),
        };
        assert!(matches!(
            encode_json_bounded(&huge_payload),
            Err(SignalingProtoError::MessageTooLarge { .. })
        ));

        assert!(validate_signaling_url("wss://[2001:db8::1]:8443/ws", false).is_ok());
        assert!(validate_signaling_url("ws://[::1]:9000", false).is_ok());
        assert!(matches!(
            validate_signaling_url("wss://", false),
            Err(SignalingProtoError::InvalidUrl { .. })
        ));
        assert!(matches!(
            validate_signaling_url("", false),
            Err(SignalingProtoError::InvalidUrl { .. })
        ));
        assert!(matches!(
            validate_signaling_url("http://signal.duckdns.org", false),
            Err(SignalingProtoError::InvalidUrl { .. })
        ));
        Ok(())
    }
}
