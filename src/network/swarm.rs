//! Конфигурация `PeerlyBehaviour` и сборка `Swarm` (TCP + Noise + Yamux + mDNS + Identify + CBOR).

use super::model::protocol::{
    MAX_REQUEST_SIZE, MAX_RESPONSE_SIZE, Request, Response, TRANSFER_PROTOCOL,
};
use crate::errors::{Network, PeerlyError};
use libp2p::request_response::{self, ProtocolSupport, cbor};
use libp2p::{
    StreamProtocol, Swarm, SwarmBuilder, identify, identity::Keypair, mdns, noise, quic,
    swarm::NetworkBehaviour, tcp, upnp, yamux,
};
use std::time::Duration;

/// Таймаут одного request-response обмена (включая ожидание решения получателя по офферу).
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
/// Интервал QUIC keep-alive для удержания NAT-маппинга на роутерах.
const QUIC_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(12);
/// Максимальное окно простоя QUIC и Swarm-соединений до разрыва по таймауту.
const TRANSPORT_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// Комбинированное сетевое поведение узла Peerly (`mDNS`, `UPnP`, `Identify`, `request-response`).
#[allow(
    unreachable_code,
    reason = "Генерируется внутри derive-макроса NetworkBehaviour из libp2p 0.57"
)]
#[derive(NetworkBehaviour)]
pub struct PeerlyBehaviour {
    pub mdns: mdns::tokio::Behaviour,
    pub upnp: upnp::tokio::Behaviour,
    pub identify: identify::Behaviour,
    pub messages: cbor::Behaviour<Request, Response>,
}

/// Собирает `Swarm` с TCP+Noise+Yamux и QUIC, без relay (`p2p-circuit`).
pub fn build_swarm(keypair: Keypair, version: &str) -> Result<Swarm<PeerlyBehaviour>, PeerlyError> {
    let swarm = SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            yamux::Config::default,
        )
        .map_err(|e| Network::BuildTransport(e.into()))?
        .with_quic_config(|mut quic_cfg: quic::Config| {
            quic_cfg.keep_alive_interval = QUIC_KEEP_ALIVE_INTERVAL;
            quic_cfg.max_idle_timeout =
                u32::try_from(TRANSPORT_IDLE_TIMEOUT.as_millis()).unwrap_or(90_000);
            quic_cfg
        })
        .with_behaviour(|key| {
            let mdns =
                mdns::tokio::Behaviour::new(mdns::Config::default(), key.public().to_peer_id())?;

            let upnp = upnp::tokio::Behaviour::default();

            let identify = identify::Behaviour::new(identify::Config::new(
                format!("/peerly/{version}"),
                key.public(),
            ));

            let codec = cbor::codec::Codec::<Request, Response>::default()
                .set_request_size_maximum(MAX_REQUEST_SIZE)
                .set_response_size_maximum(MAX_RESPONSE_SIZE);

            let messages = cbor::Behaviour::<Request, Response>::with_codec(
                codec,
                [(
                    StreamProtocol::new(TRANSFER_PROTOCOL),
                    ProtocolSupport::Full,
                )],
                request_response::Config::default().with_request_timeout(REQUEST_TIMEOUT),
            );

            Ok(PeerlyBehaviour {
                mdns,
                upnp,
                identify,
                messages,
            })
        })
        .map_err(|e| Network::BuildSwarm(e.into()))?
        .with_swarm_config(|c| c.with_idle_connection_timeout(TRANSPORT_IDLE_TIMEOUT))
        .build();

    Ok(swarm)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Проверяет сборку `Swarm` для нового Ed25519-ключа и сохранение `PeerId`.
    #[tokio::test]
    async fn builds_swarm_with_matching_peer_id() -> Result<(), Box<dyn std::error::Error>> {
        let keypair = Keypair::generate_ed25519();
        let expected_peer = keypair.public().to_peer_id();
        let swarm = build_swarm(keypair, "1.0.0")?;
        assert_eq!(*swarm.local_peer_id(), expected_peer);
        Ok(())
    }
}
