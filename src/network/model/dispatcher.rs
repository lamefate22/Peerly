//! Трекер исходящих сетевых запросов и ожидающих входящих предложений.

use super::protocol::{FileOfferRequest, Response};
use libp2p::{
    PeerId,
    request_response::{InboundRequestId, OutboundRequestId, ResponseChannel},
};
use std::collections::HashMap;
use uuid::Uuid;

/// Контекст исходящего сетевого запроса для сопоставления с будущим ответом или сбоем.
#[derive(Debug)]
pub enum PendingRequest {
    /// Ожидается решение получателя на предложение файлов.
    OfferFile { peer: PeerId, transfer_id: Uuid },
    /// Ожидается подтверждение готовности получателя к отдаче чанков.
    StartTransfer { peer: PeerId, transfer_id: Uuid },
    /// Ожидается очередной чанк файла от отправителя.
    GetChunk {
        chunk_index: u64,
        transfer_id: Uuid,
        peer: PeerId,
        file_index: u32,
    },
    /// Ожидается подтверждение завершения передачи от отправителя.
    Complete { peer: PeerId, transfer_id: Uuid },
    /// Ожидается подтверждение отмены передачи.
    Cancel { peer: PeerId, transfer_id: Uuid },
}

impl PendingRequest {
    /// Возвращает `PeerId` удалённой стороны, которой отправлен запрос.
    pub fn peer(&self) -> PeerId {
        match self {
            Self::OfferFile { peer, .. }
            | Self::StartTransfer { peer, .. }
            | Self::GetChunk { peer, .. }
            | Self::Complete { peer, .. }
            | Self::Cancel { peer, .. } => *peer,
        }
    }

    /// Возвращает идентификатор передачи, к которой относится запрос.
    pub fn transfer_id(&self) -> Uuid {
        match self {
            Self::OfferFile { transfer_id, .. }
            | Self::StartTransfer { transfer_id, .. }
            | Self::GetChunk { transfer_id, .. }
            | Self::Complete { transfer_id, .. }
            | Self::Cancel { transfer_id, .. } => *transfer_id,
        }
    }
}

/// Входящее предложение файла, ожидающее явного решения пользователя.
pub struct PendingOffer {
    pub offer: FileOfferRequest,
    pub channel: ResponseChannel<Response>,
}

/// Диспетчер активных исходящих запросов и ожидающих входящих предложений.
#[derive(Default)]
pub struct RequestDispatcher {
    /// Отправленные запросы, на которые мы ждём ответ или ошибку доставки.
    pending_outbound: HashMap<OutboundRequestId, PendingRequest>,
    /// Входящие предложения файлов, на которые ещё не ответил пользователь.
    pending_offers: HashMap<InboundRequestId, PendingOffer>,
}

impl RequestDispatcher {
    /// Создаёт пустой диспетчер запросов.
    pub fn new() -> Self {
        Self::default()
    }

    /// Сохраняет контекст исходящего запроса после `send_request()`.
    pub fn store_outbound(&mut self, request_id: OutboundRequestId, pending: PendingRequest) {
        self.pending_outbound.insert(request_id, pending);
    }

    /// Забирает и удаляет контекст исходящего запроса при получении ответа или сбоя.
    pub fn take_outbound(&mut self, request_id: &OutboundRequestId) -> Option<PendingRequest> {
        self.pending_outbound.remove(request_id)
    }

    /// Сохраняет входящее предложение, пока пользователь выбирает действие.
    pub fn store_offer(&mut self, request_id: InboundRequestId, offer: PendingOffer) {
        self.pending_offers.insert(request_id, offer);
    }

    /// Забирает входящее предложение и канал ответа, чтобы отправить решение.
    pub fn take_offer(&mut self, request_id: &InboundRequestId) -> Option<PendingOffer> {
        self.pending_offers.remove(request_id)
    }

    /// Возвращает количество ожидающих исходящих запросов.
    #[cfg(test)]
    pub fn outbound_len(&self) -> usize {
        self.pending_outbound.len()
    }

    /// Проверяет, есть ли активный исходящий запрос для указанной передачи.
    pub fn has_outbound_for(&self, transfer_id: Uuid) -> bool {
        self.pending_outbound
            .values()
            .any(|req| req.transfer_id() == transfer_id)
    }

    /// Очищает все отслеживаемые запросы и неразобранные предложения.
    pub fn clear(&mut self) {
        self.pending_outbound.clear();
        self.pending_offers.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use libp2p::{
        Multiaddr, SwarmBuilder, identity,
        request_response::{Event as ReqRespEvent, Message as ReqRespMessage},
        swarm::SwarmEvent,
    };
    use std::time::Duration;

    fn test_peer_id() -> PeerId {
        identity::Keypair::generate_ed25519().public().to_peer_id()
    }

    /// Создаёт реальный `OutboundRequestId` через локальный Swarm без сетевого обмена.
    fn make_outbound_id(peer: PeerId) -> Result<OutboundRequestId, Box<dyn std::error::Error>> {
        let mut swarm = SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                libp2p::tcp::Config::default(),
                libp2p::noise::Config::new,
                libp2p::yamux::Config::default,
            )?
            .with_behaviour(|_| {
                libp2p::request_response::cbor::Behaviour::<
                    super::super::protocol::Request,
                    Response,
                >::new(
                    [(
                        libp2p::StreamProtocol::new("/peerly/transfer/1"),
                        libp2p::request_response::ProtocolSupport::Full,
                    )],
                    libp2p::request_response::Config::default(),
                )
            })?
            .build();

        let dummy_addr: Multiaddr = "/ip4/127.0.0.1/tcp/1".parse()?;
        swarm.add_peer_address(peer, dummy_addr);
        let id = swarm.behaviour_mut().send_request(
            &peer,
            super::super::protocol::Request::GetChunk(super::super::protocol::ChunkRequest {
                transfer_id: Uuid::new_v4(),
                file_index: 0,
                chunk_index: 0,
            }),
        );
        Ok(id)
    }

    /// Проверяет сохранение, извлечение и отсутствие повторного возврата исходящего запроса и `has_outbound_for`.
    #[tokio::test]
    async fn stores_and_takes_outbound_request_once() -> Result<(), Box<dyn std::error::Error>> {
        let peer = test_peer_id();
        let transfer_id = Uuid::new_v4();
        let other_tid = Uuid::new_v4();
        let request_id = make_outbound_id(peer)?;
        let mut dispatcher = RequestDispatcher::new();

        dispatcher.store_outbound(
            request_id,
            PendingRequest::GetChunk {
                peer,
                transfer_id,
                file_index: 1,
                chunk_index: 3,
            },
        );
        assert_eq!(dispatcher.outbound_len(), 1);
        assert!(dispatcher.has_outbound_for(transfer_id));
        assert!(!dispatcher.has_outbound_for(other_tid));

        let taken = dispatcher.take_outbound(&request_id);
        assert!(matches!(
            taken,
            Some(PendingRequest::GetChunk {
                peer: p,
                transfer_id: tid,
                file_index: 1,
                chunk_index: 3,
            }) if p == peer && tid == transfer_id
        ));
        assert!(!dispatcher.has_outbound_for(transfer_id));
        assert!(dispatcher.take_outbound(&request_id).is_none());
        assert_eq!(dispatcher.outbound_len(), 0);
        Ok(())
    }

    /// Проверяет очистку активных исходящих запросов.
    #[tokio::test]
    async fn clear_removes_pending_outbound() -> Result<(), Box<dyn std::error::Error>> {
        let peer = test_peer_id();
        let request_id = make_outbound_id(peer)?;
        let mut dispatcher = RequestDispatcher::new();

        dispatcher.store_outbound(
            request_id,
            PendingRequest::Complete {
                peer,
                transfer_id: Uuid::new_v4(),
            },
        );
        dispatcher.clear();

        assert_eq!(dispatcher.outbound_len(), 0);
        assert!(dispatcher.take_outbound(&request_id).is_none());
        Ok(())
    }

    /// Проверяет `store_offer` и однократный `take_offer` на реальном `InboundRequestId`.
    #[tokio::test]
    async fn stores_and_takes_inbound_offer_once() -> Result<(), Box<dyn std::error::Error>> {
        let make_swarm = || {
            SwarmBuilder::with_new_identity()
                .with_tokio()
                .with_tcp(
                    libp2p::tcp::Config::default(),
                    libp2p::noise::Config::new,
                    libp2p::yamux::Config::default,
                )
                .map_err(|e| format!("{e:?}"))?
                .with_behaviour(|_| {
                    libp2p::request_response::cbor::Behaviour::<
                        super::super::protocol::Request,
                        Response,
                    >::new(
                        [(
                            libp2p::StreamProtocol::new("/peerly/transfer/1"),
                            libp2p::request_response::ProtocolSupport::Full,
                        )],
                        libp2p::request_response::Config::default(),
                    )
                })
                .map_err(|e| format!("{e:?}"))
                .map(|b| b.build())
        };

        let mut sender = make_swarm()?;
        let mut receiver = make_swarm()?;
        receiver.listen_on("/ip4/127.0.0.1/tcp/0".parse()?)?;

        let listen_addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = receiver.select_next_some().await {
                break address;
            }
        };
        let receiver_id = *receiver.local_peer_id();
        sender.add_peer_address(receiver_id, listen_addr);

        let tid = Uuid::new_v4();
        let offer = FileOfferRequest {
            protocol_version: super::super::protocol::PROTOCOL_VERSION.into(),
            max_chunk_size: 256 * 1024,
            file_hash: [1u8; 32],
            transfer_id: tid,
            file_name: "offer.bin".into(),
            file_size: 10,
            entries: Vec::new(),
        };
        sender.behaviour_mut().send_request(
            &receiver_id,
            super::super::protocol::Request::OfferFile(offer.clone()),
        );

        let mut dispatcher = RequestDispatcher::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    _ = sender.select_next_some() => {}
                    ev = receiver.select_next_some() => {
                        if let SwarmEvent::Behaviour(ReqRespEvent::Message {
                            message: ReqRespMessage::Request {
                                request_id,
                                request: super::super::protocol::Request::OfferFile(req),
                                channel,
                            },
                            ..
                        }) = ev {
                            dispatcher.store_offer(request_id, PendingOffer { offer: req, channel });
                            let taken = dispatcher.take_offer(&request_id);
                            assert!(taken.as_ref().is_some_and(|o| o.offer.transfer_id == tid));
                            assert!(dispatcher.take_offer(&request_id).is_none());
                            break;
                        }
                    }
                }
            }
        })
        .await?;
        Ok(())
    }
}
