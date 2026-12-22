//! Реестр активных онлайн-регистраций пиров и защита от перебора кодов.

use signaling_proto::{
    CODE_LENGTH, SIGNALING_PROTOCOL_VERSION, ServerMessage, SignalingErrorCode, encode_code,
    normalize_code, validate_candidates, validate_identifier,
};
use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;
use uuid::Uuid;

/// Максимальное число IP-адресов в таблице rate-limit между циклами очистки.
const MAX_FAILED_LOOKUP_ENTRIES: usize = 50_000;
/// Максимальное число успешных lookup-запросов с одного IP в пределах `lookup_window`.
const MAX_LOOKUPS_PER_WINDOW: u32 = 20;
/// Длина окна ограничения частоты обновлений кандидатов на одно соединение.
const CANDIDATE_UPDATE_WINDOW: Duration = Duration::from_secs(10);
/// Максимальное число `UpdateCandidates` за окно для одного соединения.
const MAX_CANDIDATE_UPDATES_PER_WINDOW: u32 = 10;

/// Параметры работы регистратора signaling.
#[derive(Debug, Clone)]
pub struct RegistrarConfig {
    pub ttl: Duration,
    pub heartbeat_interval: Duration,
    pub lookup_window: Duration,
    pub max_registrations: usize,
    pub punch_delay_ms: u64,
    pub max_failed_lookups: u32,
    pub udp_echo_port: Option<u16>,
}

impl Default for RegistrarConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(90),
            heartbeat_interval: Duration::from_secs(25),
            lookup_window: Duration::from_secs(60),
            max_registrations: 10_000,
            punch_delay_ms: 150,
            max_failed_lookups: 5,
            udp_echo_port: None,
        }
    }
}

struct RegistrationEntry {
    sender: mpsc::Sender<ServerMessage>,
    last_seen: Instant,
    candidate_window_start: Instant,
    candidate_updates: u32,
    code: String,
    peer_id: String,
    candidates: Vec<String>,
}

struct LookupAttemptBucket {
    window_start: Instant,
    failures: u32,
    total_lookups: u32,
}

/// Результат успешного связывания двух пиров для синхронного прямого dial.
pub struct PunchDispatch {
    pub caller_msg: ServerMessage,
    pub target_sender: mpsc::Sender<ServerMessage>,
    pub target_msg: ServerMessage,
}

/// Параметры регистрации нового онлайн-узла на сервере signaling.
pub struct RegistrationRequest {
    pub peer_id: String,
    pub candidates: Vec<String>,
    pub protocol_version: u16,
}

/// Состояние регистратора онлайн-узлов в памяти (без хранения файлов и метаданных передач).
pub struct Registrar {
    config: RegistrarConfig,
    by_conn: HashMap<u64, RegistrationEntry>,
    by_code: HashMap<String, u64>,
    by_peer_id: HashMap<String, u64>,
    failed_lookups: HashMap<IpAddr, LookupAttemptBucket>,
    failed_lookup_order: VecDeque<(Instant, IpAddr)>,
}

impl Registrar {
    /// Создаёт пустой регистратор с указанной конфигурацией.
    pub fn new(config: RegistrarConfig) -> Self {
        Self {
            config,
            by_conn: HashMap::new(),
            by_code: HashMap::new(),
            by_peer_id: HashMap::new(),
            failed_lookups: HashMap::new(),
            failed_lookup_order: VecDeque::new(),
        }
    }

    /// Возвращает текущее число зарегистрированных соединений (используется в тестах).
    #[cfg(test)]
    fn len(&self) -> usize {
        self.by_conn.len()
    }

    /// Регистрирует или обновляет узел и выдаёт криптостойкий 12-символьный код.
    pub fn register(
        &mut self,
        conn_id: u64,
        remote_ip: IpAddr,
        request: RegistrationRequest,
        sender: mpsc::Sender<ServerMessage>,
        now: Instant,
    ) -> Result<ServerMessage, ServerMessage> {
        let RegistrationRequest {
            protocol_version,
            peer_id,
            candidates,
        } = request;
        if protocol_version != SIGNALING_PROTOCOL_VERSION {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::IncompatibleVersion,
                message: format!(
                    "Incompatible signaling protocol version: expected {SIGNALING_PROTOCOL_VERSION}, got {protocol_version}"
                ),
            });
        }

        if let Err(err) = validate_identifier(&peer_id) {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::InvalidRequest,
                message: err.to_string(),
            });
        }
        if let Err(err) = validate_candidates(&candidates) {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::InvalidRequest,
                message: err.to_string(),
            });
        }

        // Если это повторная регистрация в том же соединении, освобождаем старый код и индекс PeerId.
        if let Some(prev) = self.by_conn.remove(&conn_id) {
            self.by_code.remove(&prev.code);
            if self.by_peer_id.get(&prev.peer_id) == Some(&conn_id) {
                self.by_peer_id.remove(&prev.peer_id);
            }
        } else if self.by_conn.len() >= self.config.max_registrations {
            self.purge_expired(now);
            if self.by_conn.len() >= self.config.max_registrations {
                return Err(ServerMessage::Error {
                    code: SignalingErrorCode::Internal,
                    message: "Registrar capacity reached; try again later".into(),
                });
            }
        }

        let code = match self.generate_unique_code() {
            Ok(c) => c,
            Err(err) => {
                return Err(ServerMessage::Error {
                    code: SignalingErrorCode::Internal,
                    message: err,
                });
            }
        };

        let candidates_count = candidates.len();
        self.by_code.insert(code.clone(), conn_id);
        self.by_peer_id.insert(peer_id.clone(), conn_id);
        self.by_conn.insert(
            conn_id,
            RegistrationEntry {
                code: code.clone(),
                peer_id: peer_id.clone(),
                candidates,
                last_seen: now,
                candidate_window_start: now,
                candidate_updates: 0,
                sender,
            },
        );
        tracing::info!(conn_id, %peer_id, %remote_ip, candidates_count, "Peer registered in signaling");

        Ok(ServerMessage::Registered {
            protocol_version: SIGNALING_PROTOCOL_VERSION,
            code,
            observed_ip: Some(remote_ip.to_string()),
            udp_echo_port: self.config.udp_echo_port,
            heartbeat_interval_secs: self.config.heartbeat_interval.as_secs().max(1),
            ttl_secs: self.config.ttl.as_secs().max(1),
        })
    }

    /// Обновляет кандидаты адресов зарегистрированного узла.
    pub fn update_candidates(
        &mut self,
        conn_id: u64,
        candidates: Vec<String>,
        now: Instant,
    ) -> Result<(), ServerMessage> {
        if let Err(err) = validate_candidates(&candidates) {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::InvalidRequest,
                message: err.to_string(),
            });
        }

        let Some(entry) = self.by_conn.get_mut(&conn_id) else {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::NotRegistered,
                message: "Client must register before updating candidates".into(),
            });
        };

        if now.saturating_duration_since(entry.candidate_window_start) > CANDIDATE_UPDATE_WINDOW {
            entry.candidate_window_start = now;
            entry.candidate_updates = 1;
        } else if entry.candidate_updates >= MAX_CANDIDATE_UPDATES_PER_WINDOW {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::RateLimited,
                message: "Too many candidate updates; please wait before retrying".into(),
            });
        } else {
            entry.candidate_updates = entry.candidate_updates.saturating_add(1);
        }

        entry.candidates = candidates;
        entry.last_seen = now;
        Ok(())
    }

    /// Продлевает время жизни регистрации по heartbeat.
    pub fn heartbeat(
        &mut self,
        conn_id: u64,
        now: Instant,
    ) -> Result<ServerMessage, ServerMessage> {
        let Some(entry) = self.by_conn.get_mut(&conn_id) else {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::NotRegistered,
                message: "Client registration expired or missing".into(),
            });
        };
        entry.last_seen = now;
        Ok(ServerMessage::HeartbeatAck)
    }

    /// Ищет целевой узел по коду (с rate-limit от перебора) и готовит команды одновременного подключения.
    pub fn lookup_and_punch(
        &mut self,
        caller_conn_id: u64,
        caller_ip: IpAddr,
        raw_target_code: &str,
        now: Instant,
    ) -> Result<PunchDispatch, ServerMessage> {
        if !self.by_conn.contains_key(&caller_conn_id) {
            return Err(not_registered_error());
        }

        if self.is_rate_limited(caller_ip, now) {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::RateLimited,
                message: "Too many code lookup attempts; please wait before trying again".into(),
            });
        }
        self.record_lookup_attempt(caller_ip, now);

        let normalized = match normalize_code(raw_target_code) {
            Ok(code) => code,
            Err(err) => {
                self.record_failed_lookup(caller_ip, now);
                return Err(ServerMessage::Error {
                    code: SignalingErrorCode::InvalidRequest,
                    message: err.to_string(),
                });
            }
        };

        let Some(&target_conn_id) = self.by_code.get(&normalized) else {
            self.record_failed_lookup(caller_ip, now);
            return Err(code_not_found_error(
                "Registration code not found or peer is offline",
            ));
        };

        if target_conn_id == caller_conn_id {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::SelfLookup,
                message: "Cannot connect to your own registration code".into(),
            });
        }

        let target_expired = match self.by_conn.get(&target_conn_id) {
            Some(target) => now.saturating_duration_since(target.last_seen) > self.config.ttl,
            None => {
                self.by_code.remove(&normalized);
                self.record_failed_lookup(caller_ip, now);
                return Err(code_not_found_error(
                    "Registration code not found or peer is offline",
                ));
            }
        };

        if target_expired {
            self.unregister(target_conn_id);
            self.record_failed_lookup(caller_ip, now);
            return Err(code_not_found_error("Registration code expired"));
        }

        self.build_punch_dispatch(caller_conn_id, target_conn_id)
    }

    /// Запрашивает повторный `PunchCommand` по уже известному `PeerId` без повторного ввода кода.
    pub fn repunch_by_peer_id(
        &mut self,
        caller_conn_id: u64,
        caller_ip: IpAddr,
        raw_target_peer_id: &str,
        now: Instant,
    ) -> Result<PunchDispatch, ServerMessage> {
        if !self.by_conn.contains_key(&caller_conn_id) {
            return Err(not_registered_error());
        }

        if self.is_rate_limited(caller_ip, now) {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::RateLimited,
                message: "Too many repunch attempts; please wait before trying again".into(),
            });
        }
        self.record_lookup_attempt(caller_ip, now);

        if let Err(err) = validate_identifier(raw_target_peer_id) {
            self.record_failed_lookup(caller_ip, now);
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::InvalidRequest,
                message: err.to_string(),
            });
        }

        let target_conn_id = self.by_peer_id.get(raw_target_peer_id).copied();

        let Some(target_conn_id) = target_conn_id else {
            self.record_failed_lookup(caller_ip, now);
            return Err(code_not_found_error(
                "Target peer is not registered on signaling",
            ));
        };

        if target_conn_id == caller_conn_id {
            return Err(ServerMessage::Error {
                code: SignalingErrorCode::SelfLookup,
                message: "Cannot repunch to yourself".into(),
            });
        }

        let target_expired = match self.by_conn.get(&target_conn_id) {
            Some(target) => now.saturating_duration_since(target.last_seen) > self.config.ttl,
            None => {
                self.by_peer_id.remove(raw_target_peer_id);
                self.record_failed_lookup(caller_ip, now);
                return Err(code_not_found_error(
                    "Target peer is not registered on signaling",
                ));
            }
        };
        if target_expired {
            self.unregister(target_conn_id);
            self.record_failed_lookup(caller_ip, now);
            return Err(code_not_found_error(
                "Target peer registration expired on signaling",
            ));
        }

        self.build_punch_dispatch(caller_conn_id, target_conn_id)
    }

    fn build_punch_dispatch(
        &self,
        caller_conn_id: u64,
        target_conn_id: u64,
    ) -> Result<PunchDispatch, ServerMessage> {
        let caller = self
            .by_conn
            .get(&caller_conn_id)
            .ok_or_else(not_registered_error)?;
        let target = self.by_conn.get(&target_conn_id).ok_or_else(|| {
            code_not_found_error("Registration code not found or peer is offline")
        })?;

        let session_id = Uuid::new_v4().to_string();
        let start_after_ms = self.config.punch_delay_ms;
        tracing::info!(
            %session_id,
            caller_peer = %caller.peer_id,
            target_peer = %target.peer_id,
            caller_candidates = caller.candidates.len(),
            target_candidates = target.candidates.len(),
            "Dispatching coordinated PunchCommand"
        );

        Ok(PunchDispatch {
            caller_msg: ServerMessage::PunchCommand {
                session_id: session_id.clone(),
                peer_id: target.peer_id.clone(),
                candidates: target.candidates.clone(),
                start_after_ms,
            },
            target_sender: target.sender.clone(),
            target_msg: ServerMessage::PunchCommand {
                session_id,
                peer_id: caller.peer_id.clone(),
                candidates: caller.candidates.clone(),
                start_after_ms,
            },
        })
    }

    /// Удаляет регистрацию соединения при закрытии WebSocket.
    pub fn unregister(&mut self, conn_id: u64) {
        if let Some(entry) = self.by_conn.remove(&conn_id) {
            self.by_code.remove(&entry.code);
            if self.by_peer_id.get(&entry.peer_id) == Some(&conn_id) {
                self.by_peer_id.remove(&entry.peer_id);
            }
            tracing::info!(conn_id, peer_id = %entry.peer_id, "Peer unregistered from signaling");
        }
    }

    /// Очищает просроченные регистрации и устаревшие счётчики неудачных попыток.
    pub fn purge_expired(&mut self, now: Instant) -> usize {
        let ttl = self.config.ttl;
        let mut removed = 0usize;
        let by_code = &mut self.by_code;
        let by_peer_id = &mut self.by_peer_id;
        self.by_conn.retain(|conn_id, entry| {
            if now.saturating_duration_since(entry.last_seen) > ttl {
                by_code.remove(&entry.code);
                if by_peer_id.get(&entry.peer_id) == Some(conn_id) {
                    by_peer_id.remove(&entry.peer_id);
                }
                removed += 1;
                false
            } else {
                true
            }
        });

        let window = self.config.lookup_window;
        self.failed_lookups
            .retain(|_, bucket| now.saturating_duration_since(bucket.window_start) <= window);

        removed
    }

    fn is_rate_limited(&mut self, ip: IpAddr, now: Instant) -> bool {
        let Some(bucket) = self.failed_lookups.get(&ip) else {
            return false;
        };
        if now.saturating_duration_since(bucket.window_start) > self.config.lookup_window {
            self.failed_lookups.remove(&ip);
            return false;
        }
        bucket.failures >= self.config.max_failed_lookups
            || bucket.total_lookups >= MAX_LOOKUPS_PER_WINDOW
    }

    fn ensure_lookup_bucket_capacity(&mut self, ip: IpAddr, now: Instant) {
        if self.failed_lookups.contains_key(&ip)
            || self.failed_lookups.len() < MAX_FAILED_LOOKUP_ENTRIES
        {
            return;
        }
        let window = self.config.lookup_window;
        while let Some(&(ts, front_ip)) = self.failed_lookup_order.front() {
            let expired = now.saturating_duration_since(ts) > window;
            if !expired && self.failed_lookups.len() < MAX_FAILED_LOOKUP_ENTRIES {
                break;
            }
            self.failed_lookup_order.pop_front();
            if self
                .failed_lookups
                .get(&front_ip)
                .is_some_and(|bucket| bucket.window_start == ts)
            {
                self.failed_lookups.remove(&front_ip);
            }
        }
    }

    fn record_lookup_attempt(&mut self, ip: IpAddr, now: Instant) {
        self.ensure_lookup_bucket_capacity(ip, now);
        let window = self.config.lookup_window;
        match self.failed_lookups.get_mut(&ip) {
            Some(bucket) if now.saturating_duration_since(bucket.window_start) <= window => {
                bucket.total_lookups = bucket.total_lookups.saturating_add(1);
            }
            _ => {
                self.failed_lookups.insert(
                    ip,
                    LookupAttemptBucket {
                        window_start: now,
                        failures: 0,
                        total_lookups: 1,
                    },
                );
                self.failed_lookup_order.push_back((now, ip));
            }
        }
    }

    fn record_failed_lookup(&mut self, ip: IpAddr, now: Instant) {
        self.ensure_lookup_bucket_capacity(ip, now);
        let window = self.config.lookup_window;
        match self.failed_lookups.get_mut(&ip) {
            Some(bucket) if now.saturating_duration_since(bucket.window_start) <= window => {
                bucket.failures = bucket.failures.saturating_add(1);
            }
            _ => {
                self.failed_lookups.insert(
                    ip,
                    LookupAttemptBucket {
                        window_start: now,
                        failures: 1,
                        total_lookups: 1,
                    },
                );
                self.failed_lookup_order.push_back((now, ip));
            }
        }
    }

    fn generate_unique_code(&self) -> Result<String, String> {
        let mut bytes = [0u8; CODE_LENGTH];
        for _ in 0..32 {
            getrandom::fill(&mut bytes).map_err(|err| format!("CSPRNG error: {err}"))?;
            let candidate = encode_code(&bytes);
            if !self.by_code.contains_key(&candidate) {
                return Ok(candidate);
            }
        }
        Err("Failed to allocate unique registration code".into())
    }
}

fn not_registered_error() -> ServerMessage {
    ServerMessage::Error {
        code: SignalingErrorCode::NotRegistered,
        message: "Caller must register before looking up a peer".into(),
    }
}

fn code_not_found_error(message: &str) -> ServerMessage {
    ServerMessage::Error {
        code: SignalingErrorCode::CodeNotFound,
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn test_ip(last_octet: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(192, 0, 2, last_octet))
    }

    /// Проверяет выдачу уникального кода, связывание двух пиров и очистку при отключении.
    #[tokio::test]
    async fn registers_peers_dispatches_punch_and_unregisters()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut reg = Registrar::new(RegistrarConfig::default());
        let now = Instant::now();
        let (tx_a, _rx_a) = mpsc::channel(8);
        let (tx_b, _rx_b) = mpsc::channel(8);

        let ServerMessage::Registered { code: code_a, .. } = reg
            .register(
                1,
                test_ip(10),
                RegistrationRequest {
                    protocol_version: SIGNALING_PROTOCOL_VERSION,
                    peer_id: "12D3KooWPeerA".into(),
                    candidates: vec!["/ip4/198.51.100.10/udp/4001/quic-v1".into()],
                },
                tx_a,
                now,
            )
            .map_err(|e| format!("{e:?}"))?
        else {
            return Err("expected Registered for A".into());
        };

        let ServerMessage::Registered { code: code_b, .. } = reg
            .register(
                2,
                test_ip(20),
                RegistrationRequest {
                    protocol_version: SIGNALING_PROTOCOL_VERSION,
                    peer_id: "12D3KooWPeerB".into(),
                    candidates: vec!["/ip4/198.51.100.20/udp/4002/quic-v1".into()],
                },
                tx_b,
                now,
            )
            .map_err(|e| format!("{e:?}"))?
        else {
            return Err("expected Registered for B".into());
        };
        assert_ne!(code_a, code_b);

        let dispatch = reg
            .lookup_and_punch(1, test_ip(10), &code_b, now)
            .map_err(|e| format!("{e:?}"))?;
        assert!(matches!(
            dispatch.caller_msg,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == "12D3KooWPeerB"
        ));
        assert!(matches!(
            dispatch.target_msg,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == "12D3KooWPeerA"
        ));

        reg.unregister(2);
        let err = reg
            .lookup_and_punch(1, test_ip(10), &code_b, now)
            .err()
            .ok_or("expected error after unregister")?;
        assert!(matches!(
            err,
            ServerMessage::Error {
                code: SignalingErrorCode::CodeNotFound,
                ..
            }
        ));
        Ok(())
    }

    /// Проверяет rate-limit против перебора кодов и истечение TTL без sleep.
    #[tokio::test]
    async fn enforces_rate_limit_and_ttl_expiration() -> Result<(), Box<dyn std::error::Error>> {
        let cfg = RegistrarConfig {
            ttl: Duration::from_secs(30),
            max_failed_lookups: 2,
            lookup_window: Duration::from_secs(60),
            ..Default::default()
        };

        let mut reg = Registrar::new(cfg);
        let (tx_a, _rx_a) = mpsc::channel(8);
        let (tx_b, _rx_b) = mpsc::channel(8);
        let t0 = Instant::now();

        reg.register(
            1,
            test_ip(1),
            RegistrationRequest {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: "peer-a".into(),
                candidates: vec![],
            },
            tx_a,
            t0,
        )
        .map_err(|e| format!("{e:?}"))?;
        let ServerMessage::Registered { code: code_b, .. } = reg
            .register(
                2,
                test_ip(2),
                RegistrationRequest {
                    protocol_version: SIGNALING_PROTOCOL_VERSION,
                    peer_id: "peer-b".into(),
                    candidates: vec![],
                },
                tx_b,
                t0,
            )
            .map_err(|e| format!("{e:?}"))?
        else {
            return Err("expected Registered".into());
        };

        // Первые 2 неверные попытки возвращают CodeNotFound, 3-я блокируется RateLimited.
        for _ in 0..2 {
            let err = reg
                .lookup_and_punch(1, test_ip(1), "2345-6789-ABCD", t0)
                .err()
                .ok_or("expected miss")?;
            assert!(matches!(
                err,
                ServerMessage::Error {
                    code: SignalingErrorCode::CodeNotFound,
                    ..
                }
            ));
        }
        let limited = reg
            .lookup_and_punch(1, test_ip(1), &code_b, t0)
            .err()
            .ok_or("expected rate limit")?;
        assert!(matches!(
            limited,
            ServerMessage::Error {
                code: SignalingErrorCode::RateLimited,
                ..
            }
        ));

        // Продвигаем время для узла A, но не для узла B -> B удаляется по TTL.
        let t1 = t0 + Duration::from_secs(20);
        reg.heartbeat(1, t1).map_err(|e| format!("{e:?}"))?;
        let t2 = t1 + Duration::from_secs(15);
        assert_eq!(reg.purge_expired(t2), 1);
        assert_eq!(reg.len(), 1);
        Ok(())
    }

    /// Проверяет несовместимость протокола, поиск собственного кода, обновление кандидатов и очистку простоя.
    #[test]
    fn handles_version_mismatch_self_lookup_and_candidate_updates()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut reg = Registrar::new(RegistrarConfig::default());
        let now = Instant::now();
        let (tx_a, _rx_a) = mpsc::channel(8);

        let bad_ver = reg.register(
            1,
            test_ip(1),
            RegistrationRequest {
                protocol_version: SIGNALING_PROTOCOL_VERSION + 1,
                peer_id: "peer-a".into(),
                candidates: vec![],
            },
            tx_a.clone(),
            now,
        );
        assert!(matches!(
            bad_ver,
            Err(ServerMessage::Error {
                code: SignalingErrorCode::IncompatibleVersion,
                ..
            })
        ));

        let ServerMessage::Registered { code, .. } = reg
            .register(
                1,
                test_ip(1),
                RegistrationRequest {
                    protocol_version: SIGNALING_PROTOCOL_VERSION,
                    peer_id: "peer-a".into(),
                    candidates: vec!["/ip4/127.0.0.1/tcp/5001".into()],
                },
                tx_a,
                now,
            )
            .map_err(|e| format!("{e:?}"))?
        else {
            return Err("expected Registered".into());
        };

        // Поиск собственного кода должен возвращать SelfLookup.
        let self_err = reg
            .lookup_and_punch(1, test_ip(1), &code, now)
            .err()
            .ok_or("expected self lookup error")?;
        assert!(matches!(
            self_err,
            ServerMessage::Error {
                code: SignalingErrorCode::SelfLookup,
                ..
            }
        ));

        // Обновление кандидатов и heartbeat от незарегистрированного conn_id отвергаются.
        assert!(reg.update_candidates(999, vec![], now).is_err());
        assert!(reg.heartbeat(999, now).is_err());
        reg.update_candidates(1, vec!["/ip4/127.0.0.1/udp/5002/quic-v1".into()], now)
            .map_err(|e| format!("{e:?}"))?;
        assert_eq!(reg.len(), 1);
        Ok(())
    }

    /// Проверяет повторный punch по `PeerId` для переподключения и отклонённые некорректные цели.
    #[test]
    fn repunch_by_peer_id_dispatches_and_validates_target_and_self()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut reg = Registrar::new(RegistrarConfig::default());
        let now = Instant::now();
        let (tx_a, mut rx_a) = mpsc::channel(8);
        let (tx_b, mut rx_b) = mpsc::channel(8);

        reg.register(
            1,
            test_ip(1),
            RegistrationRequest {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: "peer-a".into(),
                candidates: vec!["/ip4/127.0.0.1/tcp/4001".into()],
            },
            tx_a,
            now,
        )
        .map_err(|e| format!("{e:?}"))?;

        reg.register(
            2,
            test_ip(2),
            RegistrationRequest {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: "peer-b".into(),
                candidates: vec!["/ip4/127.0.0.1/tcp/4002".into()],
            },
            tx_b,
            now,
        )
        .map_err(|e| format!("{e:?}"))?;

        // Re-punch для себя запрещён (SelfLookup).
        let self_err = reg
            .repunch_by_peer_id(1, test_ip(1), "peer-a", now)
            .err()
            .ok_or("expected self repunch error")?;
        assert!(matches!(
            self_err,
            ServerMessage::Error {
                code: SignalingErrorCode::SelfLookup,
                ..
            }
        ));

        // Неизвестный PeerId -> CodeNotFound.
        let miss_err = reg
            .repunch_by_peer_id(1, test_ip(1), "peer-missing", now)
            .err()
            .ok_or("expected missing repunch error")?;
        assert!(matches!(
            miss_err,
            ServerMessage::Error {
                code: SignalingErrorCode::CodeNotFound,
                ..
            }
        ));

        // Успешный re-punch возвращает PunchDispatch для обоих участников.
        let dispatch = reg
            .repunch_by_peer_id(1, test_ip(1), "peer-b", now)
            .map_err(|e| format!("{e:?}"))?;
        assert!(matches!(
            dispatch.caller_msg,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == "peer-b"
        ));
        assert!(matches!(
            dispatch.target_msg,
            ServerMessage::PunchCommand { ref peer_id, .. } if peer_id == "peer-a"
        ));
        dispatch.target_sender.try_send(dispatch.target_msg)?;
        let to_b = rx_b.try_recv()?;
        assert!(matches!(
            to_b,
            ServerMessage::PunchCommand { peer_id, .. } if peer_id == "peer-a"
        ));
        assert!(rx_a.try_recv().is_err());
        Ok(())
    }

    /// Проверяет лимит успешных lookup (`MAX_LOOKUPS_PER_WINDOW`), вытеснение старых записей
    /// при достижении `MAX_FAILED_LOOKUP_ENTRIES` и rate-limit для `UpdateCandidates`.
    #[test]
    fn enforces_lookup_window_capacity_eviction_and_candidate_throttle()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut reg = Registrar::new(RegistrarConfig {
            max_failed_lookups: 100,
            ..RegistrarConfig::default()
        });
        let now = Instant::now();
        let (tx_a, _rx_a) = mpsc::channel(8);
        let (tx_b, _rx_b) = mpsc::channel(8);

        reg.register(
            1,
            test_ip(1),
            RegistrationRequest {
                protocol_version: SIGNALING_PROTOCOL_VERSION,
                peer_id: "peer-a".into(),
                candidates: vec![],
            },
            tx_a,
            now,
        )
        .map_err(|e| format!("{e:?}"))?;
        let ServerMessage::Registered { code: code_b, .. } = reg
            .register(
                2,
                test_ip(2),
                RegistrationRequest {
                    protocol_version: SIGNALING_PROTOCOL_VERSION,
                    peer_id: "peer-b".into(),
                    candidates: vec![],
                },
                tx_b,
                now,
            )
            .map_err(|e| format!("{e:?}"))?
        else {
            return Err("expected Registered".into());
        };

        // `MAX_LOOKUPS_PER_WINDOW` ограничивает даже валидные lookup-запросы с одного IP.
        let caller_ip = test_ip(10);
        for _ in 0..MAX_LOOKUPS_PER_WINDOW {
            let _ = reg.lookup_and_punch(1, caller_ip, &code_b, now);
        }
        let limited = reg
            .lookup_and_punch(1, caller_ip, &code_b, now)
            .err()
            .ok_or("expected rate limit after MAX_LOOKUPS_PER_WINDOW")?;
        assert!(matches!(
            limited,
            ServerMessage::Error {
                code: SignalingErrorCode::RateLimited,
                ..
            }
        ));

        // Переполнение `failed_lookups` вытесняет самую старую запись без паники и роста выше лимита.
        for i in 0..(MAX_FAILED_LOOKUP_ENTRIES + 5) {
            let a = u8::try_from((i >> 8) & 0xFF).unwrap_or(1).max(1);
            let b = u8::try_from(i & 0xFF).unwrap_or(0);
            let ip = IpAddr::V4(std::net::Ipv4Addr::new(10, a, b, 1));
            reg.record_failed_lookup(
                ip,
                now + Duration::from_millis(u64::try_from(i).unwrap_or(0)),
            );
        }
        assert!(reg.failed_lookups.len() <= MAX_FAILED_LOOKUP_ENTRIES);

        // `UpdateCandidates` ограничивается `MAX_CANDIDATE_UPDATES_PER_WINDOW` в окне 10s.
        for _ in 0..MAX_CANDIDATE_UPDATES_PER_WINDOW {
            reg.update_candidates(1, vec!["/ip4/127.0.0.1/tcp/4001".into()], now)
                .map_err(|e| format!("{e:?}"))?;
        }
        let cand_limited = reg
            .update_candidates(1, vec!["/ip4/127.0.0.1/tcp/4001".into()], now)
            .err()
            .ok_or("expected candidate update rate limit")?;
        assert!(matches!(
            cand_limited,
            ServerMessage::Error {
                code: SignalingErrorCode::RateLimited,
                ..
            }
        ));

        // После истечения окна лимит `UpdateCandidates` сбрасывается.
        reg.update_candidates(
            1,
            vec!["/ip4/127.0.0.1/tcp/4001".into()],
            now + CANDIDATE_UPDATE_WINDOW + Duration::from_secs(1),
        )
        .map_err(|e| format!("{e:?}"))?;

        Ok(())
    }
}
