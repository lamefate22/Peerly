//! Клиент UPnP IGD с явной привязкой SSDP-поиска к локальным LAN IPv4-интерфейсам.
//!
//! В отличие от `libp2p-upnp` (который всегда биндится на `0.0.0.0:0` и промахивается
//! мимо физического роутера при активных VPN/TUN/Radmin-адаптерах), этот модуль
//! отправляет SSDP `M-SEARCH` отдельно с каждого физического LAN IPv4-адреса,
//! пробрасывает `TCP`- и `UDP/QUIC`-порты через найденный шлюз, периодически
//! продлевает аренду и аккуратно удаляет маппинги при завершении работы.

use super::signaling;
use igd_next::{
    AddAnyPortError, AddPortError, PortMappingProtocol, SearchOptions,
    aio::{
        Gateway,
        tokio::{Tokio, search_gateway},
    },
};
use libp2p::{Multiaddr, multiaddr::Protocol};
use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4},
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
    time::Instant,
};

/// Описание создаваемых правил проброса портов на роутере.
const UPNP_DESCRIPTION: &str = "Peerly";
/// Срок аренды проброса порта на роутере (1 час).
const UPNP_LEASE_DURATION_SECS: u32 = 3600;
/// Интервал продления активных правил проброса портов.
const UPNP_RENEW_INTERVAL: Duration = Duration::from_secs(1800);
/// Общий таймаут SSDP-поиска на одном LAN-интерфейсе.
const UPNP_SEARCH_TIMEOUT: Duration = Duration::from_secs(4);
/// Таймаут ожидания одного SSDP-ответа.
const UPNP_SINGLE_SEARCH_TIMEOUT: Duration = Duration::from_secs(2);
/// Пауза между повторными попытками поиска шлюза UPnP.
const UPNP_RETRY_INTERVAL: Duration = Duration::from_secs(60);
/// Максимальное число автоматических попыток поиска до появления новых listen-адресов.
const MAX_SEARCH_ATTEMPTS: u8 = 5;
/// Общий бюджет времени на удаление правил проброса при выходе.
const UPNP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// События от фонового воркера UPnP в главный цикл ядра.
#[derive(Debug, Clone)]
pub enum UpnpEvent {
    /// Внешний порт успешно проброшен на роутере.
    Mapped {
        /// Локальный адрес прослушивания, для которого создан проброс.
        local_addr: Multiaddr,
        /// Внешний адрес, возвращённый шлюзом.
        external_addr: Multiaddr,
    },
    /// Ранее созданное правило проброса было снято или не удалось продлить.
    Removed {
        /// Внешний адрес снятого правила.
        external_addr: Multiaddr,
    },
    /// Ни один физический LAN-интерфейс не обнаружил UPnP IGD шлюз.
    GatewayNotFound,
    /// Шлюз ответил, но сообщил непубличный внешний IP (двойной NAT / CGNAT).
    NonRoutableGateway {
        /// Непубличный внешний IPv4/IPv6 адрес, который сообщил шлюз.
        ip: IpAddr,
    },
}

/// Описание локального сокета, подлежащего пробросу через UPnP.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ListenMapping {
    local_addr: Multiaddr,
    local_socket: SocketAddrV4,
    protocol: PortMappingProtocol,
}

/// Активно удерживаемое правило проброса на найденном шлюзе.
#[derive(Debug, Clone)]
struct ActiveMapping {
    local_addr: Multiaddr,
    external_addr: Multiaddr,
    lease_secs: u32,
    local_socket: SocketAddrV4,
    external_port: u16,
    protocol: PortMappingProtocol,
}

/// Состояние найденного шлюза и выбранного физического LAN IPv4-интерфейса.
struct ConnectedGateway {
    gateway: Gateway<Tokio>,
    external_ip: IpAddr,
    lan_ip: Ipv4Addr,
}

/// Проверяет, подходит ли локальный IPv4-адрес для SSDP-поиска UPnP (только физический LAN).
fn is_lan_ipv4_for_upnp(ip: Ipv4Addr) -> bool {
    ip.is_private() && !signaling::is_virtual_or_shared_ipv4(ip.octets())
}

/// Извлекает уникальные физические LAN IPv4-адреса (без `127.x`, TUN, Radmin, CGNAT).
fn extract_lan_ips(listen_addrs: &[Multiaddr]) -> Vec<Ipv4Addr> {
    let mut seen: HashSet<Ipv4Addr> = HashSet::new();
    let mut out: Vec<Ipv4Addr> = Vec::new();
    for addr in listen_addrs {
        if let Some(Protocol::Ip4(ip)) = addr.iter().next()
            && is_lan_ipv4_for_upnp(ip)
            && seen.insert(ip)
        {
            out.push(ip);
        }
    }
    out
}

/// Преобразует `Multiaddr` (`TCP` или `UDP/QUIC`) в описание правила проброса для заданного `lan_ip`.
fn mappings_for_lan_ip(listen_addrs: &[Multiaddr], lan_ip: Ipv4Addr) -> Vec<ListenMapping> {
    let mut seen: HashSet<(PortMappingProtocol, u16)> = HashSet::new();
    let mut out: Vec<ListenMapping> = Vec::new();
    for addr in listen_addrs {
        if addr.iter().any(|p| matches!(p, Protocol::P2pCircuit)) {
            continue;
        }
        let mut iter = addr.iter();
        let Some(Protocol::Ip4(ip)) = iter.next() else {
            continue;
        };
        if ip != lan_ip {
            continue;
        }
        let (protocol, port) = match iter.next() {
            Some(Protocol::Tcp(port)) if port > 0 => (PortMappingProtocol::TCP, port),
            Some(Protocol::Udp(port))
                if port > 0 && matches!(iter.next(), Some(Protocol::QuicV1)) =>
            {
                (PortMappingProtocol::UDP, port)
            }
            _ => continue,
        };
        if seen.insert((protocol, port)) {
            out.push(ListenMapping {
                local_addr: addr.clone(),
                local_socket: SocketAddrV4::new(ip, port),
                protocol,
            });
        }
    }
    out
}

/// Формирует внешний `Multiaddr` на основе публичного IP шлюза и реально выданного порта.
fn build_external_multiaddr(
    local_addr: &Multiaddr,
    external_ip: IpAddr,
    external_port: u16,
) -> Option<Multiaddr> {
    let mut iter = local_addr.iter();
    let local_first = iter.next()?;
    let ip_proto = match (local_first, external_ip) {
        (Protocol::Ip4(_), IpAddr::V4(v4)) => Protocol::Ip4(v4),
        (Protocol::Ip6(_), IpAddr::V6(v6)) => Protocol::Ip6(v6),
        _ => return None,
    };
    let mut out = Multiaddr::from(ip_proto);
    match iter.next()? {
        Protocol::Tcp(_) => {
            out.push(Protocol::Tcp(external_port));
        }
        Protocol::Udp(_) => {
            out.push(Protocol::Udp(external_port));
        }
        _ => return None,
    }
    for proto in iter {
        if !matches!(proto, Protocol::P2p(_)) {
            out.push(proto);
        }
    }
    Some(out)
}

/// Результат попытки поиска UPnP-шлюза.
enum DiscoveryResult {
    Found(ConnectedGateway),
    NonRoutable(IpAddr),
    NotFound,
}

async fn find_gateway(lan_ips: &[Ipv4Addr]) -> DiscoveryResult {
    if lan_ips.is_empty() {
        return DiscoveryResult::NotFound;
    }

    let mut tasks: JoinSet<(Ipv4Addr, Result<Gateway<Tokio>, igd_next::SearchError>)> =
        JoinSet::new();
    for &lan_ip in lan_ips {
        let mut opts = SearchOptions::default();
        opts.bind_addr = SocketAddr::new(IpAddr::V4(lan_ip), 0);
        opts.timeout = Some(UPNP_SEARCH_TIMEOUT);
        opts.single_search_timeout = Some(UPNP_SINGLE_SEARCH_TIMEOUT);
        tracing::info!(%lan_ip, "Searching for UPnP IGD gateway on LAN interface");
        tasks.spawn(async move {
            let res = search_gateway(opts).await;
            (lan_ip, res)
        });
    }

    let mut non_routable_ip: Option<IpAddr> = None;
    while let Some(joined) = tasks.join_next().await {
        let Ok((lan_ip, search_res)) = joined else {
            continue;
        };
        let gateway = match search_res {
            Ok(gw) => gw,
            Err(err) => {
                tracing::debug!(%lan_ip, %err, "No UPnP IGD response on interface");
                continue;
            }
        };
        let external_ip = match gateway.get_external_ip().await {
            Ok(ip) => ip,
            Err(err) => {
                tracing::warn!(%lan_ip, gateway = %gateway.addr, %err, "Failed to query UPnP external IP");
                continue;
            }
        };
        if !signaling::is_public_ip(external_ip) {
            tracing::warn!(
                %lan_ip,
                gateway = %gateway.addr,
                %external_ip,
                "UPnP gateway reported non-routable external IP (possible double NAT / CGNAT)"
            );
            non_routable_ip = Some(external_ip);
            continue;
        }
        tracing::info!(
            %lan_ip,
            gateway = %gateway.addr,
            %external_ip,
            "UPnP IGD gateway discovered on LAN interface"
        );
        tasks.abort_all();
        return DiscoveryResult::Found(ConnectedGateway {
            gateway,
            lan_ip,
            external_ip,
        });
    }

    match non_routable_ip {
        Some(ip) => DiscoveryResult::NonRoutable(ip),
        None => DiscoveryResult::NotFound,
    }
}

/// Пробрасывает один порт на шлюзе (сначала тот же номер порта, затем fallback на постоянную аренду или свободный порт).
async fn map_single_port(gw: &ConnectedGateway, item: &ListenMapping) -> Option<ActiveMapping> {
    let internal_socket = SocketAddr::V4(item.local_socket);
    let desired_port = item.local_socket.port();

    let (external_port, lease_secs) = match gw
        .gateway
        .add_port(
            item.protocol,
            desired_port,
            internal_socket,
            UPNP_LEASE_DURATION_SECS,
            UPNP_DESCRIPTION,
        )
        .await
    {
        Ok(()) => (desired_port, UPNP_LEASE_DURATION_SECS),
        Err(AddPortError::OnlyPermanentLeasesSupported) => {
            tracing::info!(
                protocol = ?item.protocol,
                port = desired_port,
                "UPnP gateway allows only permanent leases; retrying with lease=0"
            );
            match gw
                .gateway
                .add_port(
                    item.protocol,
                    desired_port,
                    internal_socket,
                    0,
                    UPNP_DESCRIPTION,
                )
                .await
            {
                Ok(()) => (desired_port, 0),
                Err(err) => {
                    tracing::warn!(
                        protocol = ?item.protocol,
                        local = %internal_socket,
                        %err,
                        "UPnP permanent port mapping failed"
                    );
                    return None;
                }
            }
        }
        Err(AddPortError::PortInUse) => {
            tracing::warn!(
                protocol = ?item.protocol,
                local = %internal_socket,
                "UPnP exact port mapping is in use; falling back to add_any_port"
            );
            match gw
                .gateway
                .add_any_port(
                    item.protocol,
                    internal_socket,
                    UPNP_LEASE_DURATION_SECS,
                    UPNP_DESCRIPTION,
                )
                .await
            {
                Ok(assigned) => (assigned, UPNP_LEASE_DURATION_SECS),
                Err(AddAnyPortError::OnlyPermanentLeasesSupported) => {
                    match gw
                        .gateway
                        .add_any_port(item.protocol, internal_socket, 0, UPNP_DESCRIPTION)
                        .await
                    {
                        Ok(assigned) => (assigned, 0),
                        Err(fallback_err) => {
                            tracing::warn!(
                                protocol = ?item.protocol,
                                local = %internal_socket,
                                %fallback_err,
                                "UPnP permanent fallback add_any_port failed"
                            );
                            return None;
                        }
                    }
                }
                Err(fallback_err) => {
                    tracing::warn!(
                        protocol = ?item.protocol,
                        local = %internal_socket,
                        %fallback_err,
                        "UPnP fallback add_any_port failed"
                    );
                    return None;
                }
            }
        }
        Err(err) => {
            tracing::warn!(
                protocol = ?item.protocol,
                local = %internal_socket,
                %err,
                "UPnP exact port mapping failed"
            );
            return None;
        }
    };

    let Some(external_addr) =
        build_external_multiaddr(&item.local_addr, gw.external_ip, external_port)
    else {
        tracing::warn!(
            protocol = ?item.protocol,
            port = external_port,
            external_ip = %gw.external_ip,
            local_addr = %item.local_addr,
            "Failed to build external multiaddr; removing created UPnP mapping"
        );
        if let Err(err) = gw.gateway.remove_port(item.protocol, external_port).await {
            tracing::debug!(
                protocol = ?item.protocol,
                port = external_port,
                %err,
                "Failed to rollback UPnP mapping"
            );
        }
        return None;
    };
    tracing::info!(
        protocol = ?item.protocol,
        local = %internal_socket,
        %external_addr,
        lease_secs,
        "UPnP port mapping active"
    );
    Some(ActiveMapping {
        local_addr: item.local_addr.clone(),
        local_socket: item.local_socket,
        external_addr,
        protocol: item.protocol,
        external_port,
        lease_secs,
    })
}

/// Вычисляет момент следующего продления только если есть хотя бы один временный маппинг.
fn next_renew_deadline(
    active: &HashMap<(PortMappingProtocol, u16), ActiveMapping>,
) -> Option<Instant> {
    active
        .values()
        .any(|m| m.lease_secs > 0)
        .then(|| Instant::now() + UPNP_RENEW_INTERVAL)
}

/// Состояние попыток обнаружения UPnP-шлюза между проходами воркера.
#[derive(Default)]
struct DiscoveryState {
    next_retry: Option<Instant>,
    attempts: u8,
    notified_not_found: bool,
    notified_non_routable: bool,
}

impl DiscoveryState {
    fn reset(&mut self) {
        *self = Self::default();
    }

    fn retry_ready(&self) -> bool {
        self.next_retry
            .is_none_or(|deadline| Instant::now() >= deadline)
    }

    fn schedule_retry(&mut self) {
        self.next_retry =
            (self.attempts < MAX_SEARCH_ATTEMPTS).then(|| Instant::now() + UPNP_RETRY_INTERVAL);
    }
}

/// Выполняет одну попытку поиска шлюза и обновляет состояние повторов. Возвращает `false`, если канал закрыт.
async fn discover_gateway_step(
    lan_ips: &[Ipv4Addr],
    connected: &mut Option<ConnectedGateway>,
    discovery: &mut DiscoveryState,
    notify_not_found: bool,
    evt_tx: &mpsc::Sender<UpnpEvent>,
) -> bool {
    discovery.attempts = discovery.attempts.saturating_add(1);
    match find_gateway(lan_ips).await {
        DiscoveryResult::Found(gw) => {
            *connected = Some(gw);
            discovery.next_retry = None;
        }
        DiscoveryResult::NonRoutable(ip) => {
            if !discovery.notified_non_routable {
                discovery.notified_non_routable = true;
                if evt_tx
                    .send(UpnpEvent::NonRoutableGateway { ip })
                    .await
                    .is_err()
                {
                    return false;
                }
            }
            discovery.schedule_retry();
        }
        DiscoveryResult::NotFound => {
            if notify_not_found && !discovery.notified_not_found {
                discovery.notified_not_found = true;
                if evt_tx.send(UpnpEvent::GatewayNotFound).await.is_err() {
                    return false;
                }
            }
            discovery.schedule_retry();
        }
    }
    true
}

/// Удаляет все активные правила на шлюзе и уведомляет ядро (очистка при смене LAN IP или выходе).
async fn remove_all_mappings(
    gw: &ConnectedGateway,
    active_mappings: &mut HashMap<(PortMappingProtocol, u16), ActiveMapping>,
    evt_tx: Option<&mpsc::Sender<UpnpEvent>>,
) -> bool {
    if active_mappings.is_empty() {
        return true;
    }
    let drained: Vec<ActiveMapping> = active_mappings.drain().map(|(_, m)| m).collect();
    let cleanup = async {
        for mapping in &drained {
            if let Err(err) = gw
                .gateway
                .remove_port(mapping.protocol, mapping.external_port)
                .await
            {
                tracing::debug!(
                    protocol = ?mapping.protocol,
                    port = mapping.external_port,
                    %err,
                    "Failed to remove UPnP port mapping"
                );
            }
        }
    };
    if tokio::time::timeout(UPNP_SHUTDOWN_TIMEOUT, cleanup)
        .await
        .is_err()
    {
        tracing::debug!("Timed out removing UPnP port mappings");
    }
    if let Some(tx) = evt_tx {
        for mapping in drained {
            if tx
                .send(UpnpEvent::Removed {
                    external_addr: mapping.external_addr,
                })
                .await
                .is_err()
            {
                return false;
            }
        }
    }
    true
}

/// Запускает фоновый воркер UPnP-маппинга с привязкой к физическим LAN-интерфейсам.
///
/// При закрытии `addrs_rx` (завершение ядра) воркер снимает активные правила и выходит.
pub async fn run_worker(
    mut addrs_rx: watch::Receiver<Vec<Multiaddr>>,
    evt_tx: mpsc::Sender<UpnpEvent>,
) {
    let mut listen_addrs: Vec<Multiaddr> = addrs_rx.borrow_and_update().clone();
    let mut connected: Option<ConnectedGateway> = None;
    let mut active_mappings: HashMap<(PortMappingProtocol, u16), ActiveMapping> = HashMap::new();
    let mut discovery = DiscoveryState::default();
    let mut next_renew: Option<Instant> = None;

    // Обрабатываем стартовый снимок адресов, если он уже непустой.
    let initial_lan = extract_lan_ips(&listen_addrs);
    if !initial_lan.is_empty() {
        if !discover_gateway_step(&initial_lan, &mut connected, &mut discovery, true, &evt_tx).await
        {
            return;
        }
        if let Some(gw) = connected.as_ref() {
            if !sync_mappings(gw, &listen_addrs, &mut active_mappings, &evt_tx).await {
                let _ = remove_all_mappings(gw, &mut active_mappings, None).await;
                return;
            }
            next_renew = next_renew_deadline(&active_mappings);
        }
    }

    loop {
        let timer_target = match (&connected, next_renew, discovery.next_retry) {
            (Some(_), Some(renew), _) => Some(renew),
            (None, _, Some(retry)) => Some(retry),
            _ => None,
        };

        tokio::select! {
            changed = addrs_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let addrs = addrs_rx.borrow_and_update().clone();
                let lan_before = extract_lan_ips(&listen_addrs);
                listen_addrs = addrs;
                let lan_after = extract_lan_ips(&listen_addrs);
                if lan_after != lan_before {
                    if let Some(old_gw) = connected.take()
                        && !remove_all_mappings(&old_gw, &mut active_mappings, Some(&evt_tx)).await
                    {
                        return;
                    }
                    discovery.reset();
                    next_renew = None;
                }
                if connected.is_none()
                    && !lan_after.is_empty()
                    && discovery.attempts < MAX_SEARCH_ATTEMPTS
                    && discovery.retry_ready()
                    && !discover_gateway_step(&lan_after, &mut connected, &mut discovery, true, &evt_tx)
                        .await
                {
                    return;
                }
                if let Some(gw) = connected.as_ref() {
                    if !sync_mappings(gw, &listen_addrs, &mut active_mappings, &evt_tx).await {
                        break;
                    }
                    next_renew = next_renew_deadline(&active_mappings);
                }
            }
            _ = async {
                match timer_target {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                if let Some(gw) = connected.as_ref() {
                    let (renew_ok, had_failure) = renew_mappings(gw, &mut active_mappings, &evt_tx).await;
                    if !renew_ok {
                        break;
                    }
                    if had_failure || active_mappings.is_empty() {
                        // После сбоя продления сбрасываем шлюз и запускаем повторный поиск.
                        connected = None;
                        next_renew = None;
                        discovery.attempts = 0;
                        discovery.next_retry = Some(Instant::now() + UPNP_RETRY_INTERVAL);
                    } else {
                        next_renew = next_renew_deadline(&active_mappings);
                    }
                } else {
                    let lan_ips = extract_lan_ips(&listen_addrs);
                    if !lan_ips.is_empty() && discovery.attempts < MAX_SEARCH_ATTEMPTS {
                        if !discover_gateway_step(&lan_ips, &mut connected, &mut discovery, false, &evt_tx)
                            .await
                        {
                            return;
                        }
                        if let Some(gw_ref) = connected.as_ref() {
                            if !sync_mappings(gw_ref, &listen_addrs, &mut active_mappings, &evt_tx).await {
                                break;
                            }
                            next_renew = next_renew_deadline(&active_mappings);
                        }
                    } else {
                        discovery.next_retry = None;
                    }
                }
            }
        }
    }

    if let Some(gw) = connected.as_ref() {
        let _ = remove_all_mappings(gw, &mut active_mappings, None).await;
    }
}

/// Синхронизирует правила проброса на найденном шлюзе. Возвращает `false`, если канал событий закрыт.
async fn sync_mappings(
    gw: &ConnectedGateway,
    listen_addrs: &[Multiaddr],
    active: &mut HashMap<(PortMappingProtocol, u16), ActiveMapping>,
    evt_tx: &mpsc::Sender<UpnpEvent>,
) -> bool {
    let desired = mappings_for_lan_ip(listen_addrs, gw.lan_ip);
    for item in desired {
        let key = (item.protocol, item.local_socket.port());
        if active.contains_key(&key) {
            continue;
        }
        if let Some(mapped) = map_single_port(gw, &item).await {
            let local_addr = mapped.local_addr.clone();
            let external_addr = mapped.external_addr.clone();
            active.insert(key, mapped);
            if evt_tx
                .send(UpnpEvent::Mapped {
                    local_addr,
                    external_addr,
                })
                .await
                .is_err()
            {
                return false;
            }
        }
    }
    true
}

/// Продлевает аренду временных правил. Возвращает `(channel_alive, had_failure)`.
async fn renew_mappings(
    gw: &ConnectedGateway,
    active: &mut HashMap<(PortMappingProtocol, u16), ActiveMapping>,
    evt_tx: &mpsc::Sender<UpnpEvent>,
) -> (bool, bool) {
    let mut failed_keys: Vec<(PortMappingProtocol, u16)> = Vec::new();
    for (&key, mapping) in active.iter() {
        if mapping.lease_secs == 0 {
            continue;
        }
        let res = gw
            .gateway
            .add_port(
                mapping.protocol,
                mapping.external_port,
                SocketAddr::V4(mapping.local_socket),
                mapping.lease_secs,
                UPNP_DESCRIPTION,
            )
            .await;
        if let Err(err) = res {
            tracing::warn!(
                protocol = ?mapping.protocol,
                port = mapping.external_port,
                %err,
                "Failed to renew UPnP port mapping"
            );
            failed_keys.push(key);
        }
    }
    let had_failure = !failed_keys.is_empty();
    for key in failed_keys {
        if let Some(removed) = active.remove(&key)
            && evt_tx
                .send(UpnpEvent::Removed {
                    external_addr: removed.external_addr,
                })
                .await
                .is_err()
        {
            return (false, true);
        }
    }
    (true, had_failure)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Проверяет фильтрацию только физических LAN IPv4-адресов (без loopback, TUN, Radmin и CGNAT).
    #[test]
    fn extracts_only_physical_lan_ipv4_addresses() -> Result<(), Box<dyn std::error::Error>> {
        let addrs: Vec<Multiaddr> = vec![
            "/ip4/127.0.0.1/tcp/5001".parse()?,
            "/ip4/198.18.0.1/tcp/5001".parse()?,
            "/ip4/26.255.113.30/tcp/5001".parse()?,
            "/ip4/100.64.10.2/tcp/5001".parse()?,
            "/ip4/8.8.8.8/tcp/5001".parse()?,
            "/ip4/192.168.3.32/tcp/5001".parse()?,
            "/ip4/192.168.3.32/udp/5002/quic-v1".parse()?,
            "/ip4/10.0.0.15/tcp/5001".parse()?,
        ];

        assert_eq!(
            extract_lan_ips(&addrs),
            vec![Ipv4Addr::new(192, 168, 3, 32), Ipv4Addr::new(10, 0, 0, 15)]
        );
        Ok(())
    }

    /// Проверяет выбор TCP и QUIC-сокетов только для выигравшего LAN-интерфейса.
    #[test]
    fn selects_tcp_and_quic_mappings_for_selected_lan_ip() -> Result<(), Box<dyn std::error::Error>>
    {
        let lan_ip = Ipv4Addr::new(192, 168, 3, 32);
        let addrs: Vec<Multiaddr> = vec![
            "/ip4/192.168.3.32/tcp/61415/p2p/12D3KooWGD65Lbses2pyC7BRpTF4FyyUVUemXyPsfNbUotLRKzPa"
                .parse()?,
            "/ip4/192.168.3.32/udp/65448/quic-v1".parse()?,
            "/ip4/192.168.3.32/udp/12345".parse()?,
            "/ip4/10.0.0.15/tcp/61415".parse()?,
            "/ip4/198.18.0.1/udp/65448/quic-v1".parse()?,
        ];

        let mapped = mappings_for_lan_ip(&addrs, lan_ip);
        assert_eq!(mapped.len(), 2);
        assert_eq!(mapped[0].protocol, PortMappingProtocol::TCP);
        assert_eq!(mapped[0].local_socket, SocketAddrV4::new(lan_ip, 61415));
        assert_eq!(mapped[1].protocol, PortMappingProtocol::UDP);
        assert_eq!(mapped[1].local_socket, SocketAddrV4::new(lan_ip, 65448));
        Ok(())
    }

    /// Проверяет формирование внешнего `Multiaddr` с реально выданным роутером портом.
    #[test]
    fn builds_external_multiaddr_for_tcp_and_quic() -> Result<(), Box<dyn std::error::Error>> {
        let tcp_local: Multiaddr =
            "/ip4/192.168.3.32/tcp/61415/p2p/12D3KooWGD65Lbses2pyC7BRpTF4FyyUVUemXyPsfNbUotLRKzPa"
                .parse()?;
        let quic_local: Multiaddr = "/ip4/192.168.3.32/udp/65448/quic-v1".parse()?;
        let ext_ip = IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34));

        assert_eq!(
            build_external_multiaddr(&tcp_local, ext_ip, 41000).map(|a| a.to_string()),
            Some("/ip4/93.184.216.34/tcp/41000".to_string())
        );
        assert_eq!(
            build_external_multiaddr(&quic_local, ext_ip, 42000).map(|a| a.to_string()),
            Some("/ip4/93.184.216.34/udp/42000/quic-v1".to_string())
        );
        // Несовпадение семейства IP (локальный IPv4 vs внешний IPv6) отклоняется.
        let ext_v6: IpAddr = "2606:2800:220:1:248:1893:25c8:1946".parse()?;
        assert!(build_external_multiaddr(&tcp_local, ext_v6, 41000).is_none());
        Ok(())
    }

    /// Проверяет граничные октеты `is_lan_ipv4_for_upnp` и отсев `p2p-circuit`/порта `0` в `mappings_for_lan_ip`.
    #[test]
    fn filters_upnp_lan_ips_and_relay_mappings() -> Result<(), Box<dyn std::error::Error>> {
        assert!(is_lan_ipv4_for_upnp(Ipv4Addr::new(192, 168, 1, 10)));
        assert!(is_lan_ipv4_for_upnp(Ipv4Addr::new(172, 16, 0, 5)));
        assert!(!is_lan_ipv4_for_upnp(Ipv4Addr::new(198, 18, 0, 1)));
        assert!(!is_lan_ipv4_for_upnp(Ipv4Addr::new(100, 64, 0, 1)));
        assert!(!is_lan_ipv4_for_upnp(Ipv4Addr::new(169, 254, 1, 1)));
        assert!(!is_lan_ipv4_for_upnp(Ipv4Addr::new(0, 0, 0, 0)));

        let lan = Ipv4Addr::new(192, 168, 1, 10);
        let addrs: Vec<Multiaddr> = vec![
            "/ip4/192.168.1.10/tcp/0".parse()?,
            "/ip4/192.168.1.10/tcp/4000/p2p-circuit/p2p/12D3KooWGD65Lbses2pyC7BRpTF4FyyUVUemXyPsfNbUotLRKzPa".parse()?,
            "/ip4/192.168.1.10/tcp/4001".parse()?,
            "/ip4/192.168.1.10/tcp/4001".parse()?,
        ];
        let mappings = mappings_for_lan_ip(&addrs, lan);
        assert_eq!(mappings.len(), 1);
        assert_eq!(mappings[0].local_socket.port(), 4001);
        Ok(())
    }
}
