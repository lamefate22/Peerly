//! Обработчики событий `Swarm` и сетевого протокола `request_response`.

use super::*;

/// Преобразует ошибку исходящего сетевого запроса в короткое понятное описание.
fn format_outbound_failure(error: &OutboundFailure) -> &'static str {
    match error {
        OutboundFailure::DialFailure => "Пир недоступен",
        OutboundFailure::Timeout => "Таймаут ответа",
        OutboundFailure::ConnectionClosed => "Соединение закрыто",
        OutboundFailure::UnsupportedProtocols => "Протокол несовместим",
        OutboundFailure::Io(_) => "Сетевая ошибка",
    }
}

/// Преобразует ошибку входящего сетевого запроса в короткое понятное описание.
fn format_inbound_failure(error: &InboundFailure) -> &'static str {
    match error {
        InboundFailure::Timeout => "Таймаут запроса",
        InboundFailure::ConnectionClosed => "Соединение закрыто",
        InboundFailure::UnsupportedProtocols => "Протокол несовместим",
        InboundFailure::ResponseOmission => "Ответ не отправлен",
        InboundFailure::Io(_) => "Сетевая ошибка",
    }
}

impl CoreState {
    pub(super) fn handle_swarm_event(&mut self, event: SwarmEvent<PeerlyBehaviourEvent>) {
        match event {
            SwarmEvent::NewListenAddr { address, .. } => {
                let full_address = address.with(Protocol::P2p(*self.swarm.local_peer_id()));
                tracing::info!(address = %full_address, "Listening on address");
                if !self.listen_addresses.contains(&full_address) {
                    if !self.tun_detected && signaling::is_tun_multiaddr(&full_address) {
                        self.tun_detected = true;
                        tracing::warn!(
                            address = %full_address,
                            "Detected TUN VPN interface (198.18.0.0/15); direct internet P2P may fail unless Peerly is excluded from VPN"
                        );
                    }
                    self.listen_addresses.push(full_address);
                    self.push_signaling_candidates();
                    self.publish_snapshot();
                }
            }
            SwarmEvent::ExternalAddrConfirmed { address } => {
                tracing::info!(%address, "External address confirmed");
                self.add_confirmed_external_addr(address);
            }
            SwarmEvent::NewExternalAddrCandidate { address } => {
                tracing::info!(%address, "New external address candidate discovered");
                self.add_candidate_external_addr(address);
            }
            SwarmEvent::ConnectionEstablished {
                peer_id, endpoint, ..
            } => {
                let remote_addr = endpoint.get_remote_address().clone();
                tracing::info!(%peer_id, %remote_addr, "Connected");
                self.remember_peer_addr(peer_id, remote_addr.clone());
                self.connected_peers.insert(peer_id, remote_addr);
                if !self.resume_active_session_on_connect(peer_id) {
                    self.publish_snapshot();
                }
            }
            SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
                tracing::warn!(?peer_id, %error, "Connection error");
                let reconnecting_target = peer_id.is_some_and(|p| {
                    self.session
                        .as_ref()
                        .is_some_and(|s| s.peer_id() == p && s.is_reconnecting())
                });
                if !reconnecting_target {
                    self.set_critical_notice("Не удалось подключиться к пиру");
                    self.publish_snapshot();
                }
            }
            SwarmEvent::ConnectionClosed {
                peer_id,
                cause,
                num_established,
                ..
            } => {
                tracing::info!(%peer_id, ?cause, num_established, "Disconnected");
                if num_established == 0 {
                    self.connected_peers.remove(&peer_id);
                    enum DisconnectAction {
                        Reconnect(Uuid),
                        FailNow,
                        None,
                    }
                    let action = match self.session.as_ref() {
                        Some(session) if session.peer_id() == peer_id && !session.is_terminal() => {
                            if session.is_post_decision_active() {
                                DisconnectAction::Reconnect(session.transfer_id())
                            } else {
                                DisconnectAction::FailNow
                            }
                        }
                        _ => DisconnectAction::None,
                    };
                    match action {
                        DisconnectAction::Reconnect(transfer_id) => {
                            self.enter_reconnecting_mode(peer_id, transfer_id, "connection closed");
                        }
                        DisconnectAction::FailNow => {
                            self.fail_active_session("Соединение разорвано".into());
                        }
                        DisconnectAction::None => {
                            self.publish_snapshot();
                        }
                    }
                }
            }
            SwarmEvent::ListenerError { error, .. } => {
                tracing::warn!(%error, "Listener error");
            }
            SwarmEvent::ListenerClosed { reason, .. } => {
                tracing::info!(?reason, "Listener closed");
            }
            SwarmEvent::Behaviour(behaviour_event) => self.handle_behaviour_event(behaviour_event),
            _ => {}
        }
    }

    pub(super) fn handle_behaviour_event(&mut self, event: PeerlyBehaviourEvent) {
        match event {
            PeerlyBehaviourEvent::Mdns(mdns_event) => {
                let mut changed = false;
                match mdns_event {
                    mdns::Event::Discovered(peers) => {
                        for (peer_id, address) in peers {
                            changed |= self.catalog.discover(peer_id, address);
                        }
                    }
                    mdns::Event::Expired(peers) => {
                        for (peer_id, address) in peers {
                            changed |= self.catalog.expire(&peer_id, &address);
                        }
                    }
                }
                if changed {
                    tracing::info!(
                        peer_count = self.catalog.peers().len(),
                        "Peer catalog changed"
                    );
                    self.publish_snapshot();
                }
            }
            PeerlyBehaviourEvent::Upnp(upnp_event) => match upnp_event {
                upnp::Event::NewExternalAddr {
                    local_addr,
                    external_addr,
                } => {
                    tracing::info!(%local_addr, %external_addr, "UPnP mapped external address");
                    self.add_confirmed_external_addr(external_addr);
                }
                upnp::Event::ExpiredExternalAddr {
                    local_addr,
                    external_addr,
                } => {
                    tracing::info!(%local_addr, %external_addr, "UPnP external address expired");
                    self.confirmed_external_addresses
                        .retain(|a| a != &external_addr);
                    self.recompute_nat_status();
                    self.push_signaling_candidates();
                    self.publish_snapshot();
                }
                upnp::Event::GatewayNotFound => {
                    tracing::info!(
                        "UPnP IGD gateway not found (manual port forwarding or NAT punch required)"
                    );
                }
                upnp::Event::NonRoutableGateway => {
                    tracing::warn!(
                        "UPnP gateway has non-routable external address (possible double NAT / CGNAT)"
                    );
                }
            },
            PeerlyBehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. }) => {
                tracing::info!(
                    %peer_id,
                    observed_addr = %info.observed_addr,
                    listen_addrs = info.listen_addrs.len(),
                    "Identify info received"
                );
            }
            PeerlyBehaviourEvent::Identify(_) => {}
            PeerlyBehaviourEvent::Messages(msg_event) => self.handle_message_event(msg_event),
        }
    }

    fn handle_message_event(&mut self, event: Event<Request, Response>) {
        match event {
            Event::Message { peer, message, .. } => match message {
                Message::Request {
                    request_id,
                    request,
                    channel,
                } => self.handle_inbound_request(peer, request_id, request, channel),
                Message::Response {
                    request_id,
                    response,
                } => self.handle_outbound_response(peer, request_id, response),
            },
            Event::OutboundFailure {
                peer,
                request_id,
                error,
                ..
            } => {
                let Some(pending) = self.dispatcher.take_outbound(&request_id) else {
                    return;
                };
                if matches!(pending, PendingRequest::Cancel { .. }) {
                    return;
                }
                let transfer_id = pending.transfer_id();
                let post_decision = self.session.as_ref().and_then(|session| {
                    if session.transfer_id() == transfer_id
                        && session.peer_id() == peer
                        && !session.is_terminal()
                    {
                        Some(session.is_post_decision_active())
                    } else {
                        None
                    }
                });
                let Some(is_post_decision) = post_decision else {
                    return;
                };

                tracing::warn!(%peer, %transfer_id, %error, "Outbound request failed");
                if !matches!(error, OutboundFailure::UnsupportedProtocols) && is_post_decision {
                    if !self.swarm.is_connected(&peer) {
                        self.enter_reconnecting_mode(
                            peer,
                            transfer_id,
                            format_outbound_failure(&error),
                        );
                        return;
                    }
                    let retry_action = match pending {
                        PendingRequest::StartTransfer { .. } => Some(RetryAction::StartTransfer),
                        PendingRequest::GetChunk {
                            file_index,
                            chunk_index,
                            ..
                        } => Some(RetryAction::GetChunk {
                            file_index,
                            chunk_index,
                        }),
                        PendingRequest::Complete { .. } => Some(RetryAction::Complete),
                        PendingRequest::OfferFile { .. } | PendingRequest::Cancel { .. } => None,
                    };
                    if let Some(action) = retry_action
                        && self.schedule_transient_retry(
                            peer,
                            transfer_id,
                            action,
                            format_outbound_failure(&error),
                        )
                    {
                        return;
                    }
                }

                self.fail_active_session(format_outbound_failure(&error).into());
            }
            Event::InboundFailure {
                peer,
                request_id,
                error,
                ..
            } => {
                tracing::warn!(%peer, ?request_id, %error, "Inbound request failed");
                if self.pending_offer_id == Some(request_id) {
                    self.pending_offer_id = None;
                    self.dispatcher.take_offer(&request_id);
                }
                if self
                    .pending_temp_prep
                    .as_ref()
                    .is_some_and(|(_, id)| *id == request_id)
                {
                    self.pending_temp_prep = None;
                }
                let active_info = self.session.as_ref().and_then(|session| {
                    if session.peer_id() == peer && !session.is_terminal() {
                        Some((session.transfer_id(), session.is_post_decision_active()))
                    } else {
                        None
                    }
                });
                if let Some((transfer_id, is_post_decision)) = active_info {
                    if !matches!(error, InboundFailure::UnsupportedProtocols) && is_post_decision {
                        if !self.swarm.is_connected(&peer) {
                            self.enter_reconnecting_mode(
                                peer,
                                transfer_id,
                                format_inbound_failure(&error),
                            );
                        } else {
                            tracing::warn!(
                                %peer,
                                %transfer_id,
                                %error,
                                "Inbound failure on open connection; awaiting requester retry"
                            );
                        }
                    } else {
                        self.fail_active_session(format_inbound_failure(&error).into());
                    }
                }
            }
            Event::ResponseSent { .. } => {}
        }
    }

    fn handle_inbound_request(
        &mut self,
        peer: PeerId,
        request_id: InboundRequestId,
        request: Request,
        channel: ResponseChannel<Response>,
    ) {
        match request {
            Request::OfferFile(offer) => {
                self.handle_inbound_offer(peer, request_id, offer, channel)
            }
            Request::StartTransfer { transfer_id } => {
                self.handle_inbound_start_transfer(peer, transfer_id, channel)
            }
            Request::GetChunk(req) => self.handle_inbound_get_chunk(peer, req, channel),
            Request::Complete { transfer_id } => {
                self.handle_inbound_complete(peer, transfer_id, channel)
            }
            Request::Cancel {
                transfer_id,
                reason,
            } => self.handle_inbound_cancel(peer, transfer_id, reason, channel),
        }
    }

    fn handle_inbound_offer(
        &mut self,
        peer: PeerId,
        request_id: InboundRequestId,
        offer: FileOfferRequest,
        channel: ResponseChannel<Response>,
    ) {
        if offer.protocol_version != PROTOCOL_VERSION {
            self.send_response(
                channel,
                Response::OfferDecision(FileOfferResponse::Reject {
                    reason: format!(
                        "Incompatible protocol version: expected {PROTOCOL_VERSION}, got {}",
                        offer.protocol_version
                    ),
                }),
            );
            return;
        }

        if offer.max_chunk_size == 0 {
            self.send_response(
                channel,
                Response::OfferDecision(FileOfferResponse::Reject {
                    reason: "Invalid max_chunk_size (0)".into(),
                }),
            );
            return;
        }

        if !ActiveSession::can_start_new(&self.session) {
            self.send_response(
                channel,
                Response::OfferDecision(FileOfferResponse::Reject {
                    reason: "Peer is busy".into(),
                }),
            );
            self.set_critical_notice(format!(
                "Rejected incoming offer \"{}\" from {peer}: another transfer is active",
                offer.file_name
            ));
            self.publish_snapshot();
            return;
        }

        let incoming = match IncomingSession::from_batch_offer(
            offer.transfer_id,
            peer,
            offer.file_name.clone(),
            offer.file_size,
            offer.file_hash,
            offer.entries.clone(),
        ) {
            Ok(session) => session,
            Err(err) => {
                self.send_response(
                    channel,
                    Response::OfferDecision(FileOfferResponse::Reject {
                        reason: err.to_string(),
                    }),
                );
                return;
            }
        };

        self.chunker = None;
        self.reset_transient_offer_state();
        self.pending_offered_max_chunk = offer.max_chunk_size;
        self.pending_offer_id = Some(request_id);
        tracing::info!(
            %peer,
            transfer_id = %offer.transfer_id,
            file_name = %offer.file_name,
            file_size = offer.file_size,
            "Received incoming file offer"
        );
        self.dispatcher
            .store_offer(request_id, PendingOffer { offer, channel });
        self.session = Some(ActiveSession::Incoming(incoming));
        self.arm_offer_deadline();
        self.clear_notice();
        self.publish_snapshot();
    }

    fn handle_inbound_start_transfer(
        &mut self,
        peer: PeerId,
        transfer_id: Uuid,
        channel: ResponseChannel<Response>,
    ) {
        let Some(ActiveSession::Incoming(incoming)) = self.session.as_mut() else {
            self.send_response(
                channel,
                Response::Error {
                    reason: "No active incoming transfer".into(),
                },
            );
            return;
        };

        if incoming.peer_id() != peer
            || incoming.transfer_id() != transfer_id
            || incoming.is_terminal()
        {
            self.send_response(
                channel,
                Response::Error {
                    reason: "Transfer mismatch or no longer active".into(),
                },
            );
            return;
        }

        let next_step = match incoming.start_batch() {
            Ok(step) => step,
            Err(err) => {
                self.send_response(
                    channel,
                    Response::Error {
                        reason: err.to_string(),
                    },
                );
                return;
            }
        };

        self.send_response(channel, Response::Ack { transfer_id });
        self.arm_activity_deadline();
        self.execute_incoming_step(transfer_id, peer, next_step);
        self.publish_snapshot();
    }

    fn handle_inbound_get_chunk(
        &mut self,
        peer: PeerId,
        req: ChunkRequest,
        channel: ResponseChannel<Response>,
    ) {
        let Some(ActiveSession::Outgoing(outgoing)) = self.session.as_ref() else {
            self.send_response(
                channel,
                Response::Error {
                    reason: "No active outgoing transfer".into(),
                },
            );
            return;
        };

        if outgoing.peer_id() != peer
            || outgoing.transfer_id() != req.transfer_id
            || !outgoing.is_post_decision_active()
        {
            self.send_response(
                channel,
                Response::Error {
                    reason: "Transfer mismatch or no longer active".into(),
                },
            );
            return;
        }

        let entry = match outgoing.entry(req.file_index) {
            Ok(entry) => entry,
            Err(err) => {
                self.send_response(
                    channel,
                    Response::Error {
                        reason: err.to_string(),
                    },
                );
                return;
            }
        };
        let chunk_size = outgoing.chunk_size();
        let entry_size = entry.file_size;
        let Some(source_path) = entry.source_path.clone() else {
            self.send_response(
                channel,
                Response::Error {
                    reason: "Source path is missing".into(),
                },
            );
            return;
        };

        let chunker = if let Some((cached_idx, cached_chunker)) = self.chunker.as_ref()
            && *cached_idx == req.file_index
        {
            cached_chunker.clone()
        } else {
            let opened = match ChunkFile::new(source_path, entry_size, chunk_size) {
                Ok(c) => c,
                Err(err) => {
                    self.send_response(
                        channel,
                        Response::Error {
                            reason: err.to_string(),
                        },
                    );
                    return;
                }
            };
            self.chunker = Some((req.file_index, opened.clone()));
            opened
        };

        if let Err(err) = chunker.expected_chunk_len(req.chunk_index) {
            self.send_response(
                channel,
                Response::Error {
                    reason: err.to_string(),
                },
            );
            return;
        }

        let io_tx = self.io_tx.clone();
        let transfer_id = req.transfer_id;
        let file_index = req.file_index;
        let chunk_index = req.chunk_index;
        tokio::spawn(async move {
            let result = chunker
                .read_chunk(chunk_index)
                .await
                .map_err(|err| err.to_string());
            let _ = io_tx
                .send(IoEvent::ChunkRead {
                    transfer_id,
                    file_index,
                    chunk_index,
                    channel,
                    result,
                })
                .await;
        });
    }

    fn handle_inbound_complete(
        &mut self,
        peer: PeerId,
        transfer_id: Uuid,
        channel: ResponseChannel<Response>,
    ) {
        let Some(ActiveSession::Outgoing(outgoing)) = self.session.as_mut() else {
            self.send_response(
                channel,
                Response::Error {
                    reason: "No active outgoing transfer".into(),
                },
            );
            return;
        };

        if outgoing.peer_id() != peer || outgoing.transfer_id() != transfer_id {
            self.send_response(
                channel,
                Response::Error {
                    reason: "Transfer mismatch".into(),
                },
            );
            return;
        }

        if let Err(err) = outgoing.mark_completed() {
            self.send_response(
                channel,
                Response::Error {
                    reason: err.to_string(),
                },
            );
            return;
        }

        self.send_response(channel, Response::Ack { transfer_id });
        self.chunker = None;
        self.reset_transient_offer_state();
        tracing::info!(%peer, %transfer_id, "Outgoing transfer completed and confirmed by peer");
        self.set_info_notice("File transfer completed and verified by peer");
        self.publish_snapshot();
    }

    fn handle_inbound_cancel(
        &mut self,
        peer: PeerId,
        transfer_id: Uuid,
        reason: String,
        channel: ResponseChannel<Response>,
    ) {
        self.send_response(channel, Response::Ack { transfer_id });

        let matches_active = self.session.as_ref().is_some_and(|session| {
            session.peer_id() == peer
                && session.transfer_id() == transfer_id
                && !session.is_terminal()
        });
        if matches_active {
            tracing::info!(%peer, %transfer_id, %reason, "Transfer cancelled by remote peer");
            let preserve_partial =
                reason == CANCEL_REASON_STALLED || reason == CANCEL_REASON_RECONNECT_EXPIRED;
            if let Some(session) = self.session.as_mut() {
                session.cancel();
            }
            self.set_critical_notice(format!("Transfer cancelled by peer: {reason}"));
            if preserve_partial {
                self.release_chunker_keeping_partial();
            } else {
                self.discard_incoming_temp_if_needed();
            }
            self.reset_transient_offer_state();
            self.publish_snapshot();
        }
    }

    fn handle_outbound_response(
        &mut self,
        peer: PeerId,
        request_id: OutboundRequestId,
        response: Response,
    ) {
        let Some(pending) = self.dispatcher.take_outbound(&request_id) else {
            return;
        };

        if pending.peer() != peer {
            return;
        }
        if matches!(pending, PendingRequest::Cancel { .. }) {
            return;
        }

        let transfer_id = pending.transfer_id();
        let active_matches = self.session.as_ref().is_some_and(|session| {
            session.transfer_id() == transfer_id
                && session.peer_id() == peer
                && !session.is_terminal()
        });
        if !active_matches {
            return;
        }

        self.transient_retry_count = 0;
        if let Some(session) = self.session.as_mut()
            && session.is_reconnecting()
        {
            session.set_reconnecting(false);
            self.reconnect_deadline = None;
            self.repunch_deadline = None;
            self.clear_notice();
        }

        match pending {
            PendingRequest::OfferFile { .. } => {
                self.handle_offer_response(peer, transfer_id, response)
            }
            PendingRequest::StartTransfer { .. } => {
                self.handle_start_ack_response(transfer_id, response)
            }
            PendingRequest::GetChunk {
                file_index,
                chunk_index,
                ..
            } => self.handle_chunk_response(transfer_id, file_index, chunk_index, response),
            PendingRequest::Complete { .. } => {
                self.handle_complete_ack_response(transfer_id, response)
            }
            PendingRequest::Cancel { .. } => {}
        }
    }

    pub(super) fn handle_offer_response(
        &mut self,
        peer: PeerId,
        transfer_id: Uuid,
        response: Response,
    ) {
        match response {
            Response::OfferDecision(FileOfferResponse::Accept {
                protocol_version,
                transfer_id: resp_tid,
                chunk_size,
                resume_chunks,
            }) => {
                self.offer_deadline = None;
                if protocol_version != PROTOCOL_VERSION {
                    self.fail_active_session(format!(
                        "Incompatible protocol version from peer: {protocol_version}"
                    ));
                    return;
                }
                if resp_tid != transfer_id {
                    self.fail_active_session("Offer response transfer_id mismatch".into());
                    return;
                }
                let offered_limit = self.active_config.network.chunk_size.min(MAX_CHUNK_SIZE);
                if chunk_size == 0 || chunk_size > offered_limit {
                    self.fail_active_session(format!(
                        "Peer selected invalid chunk size: {chunk_size}"
                    ));
                    return;
                }

                let Some(ActiveSession::Outgoing(outgoing)) = self.session.as_mut() else {
                    return;
                };
                if let Err(err) =
                    outgoing.accept_and_prepare_with_resume(chunk_size, &resume_chunks)
                {
                    self.fail_active_session(err.to_string());
                    return;
                }

                self.chunker = None;

                tracing::info!(%peer, %transfer_id, chunk_size, "Peer accepted file offer");
                let req_id = self
                    .swarm
                    .behaviour_mut()
                    .messages
                    .send_request(&peer, Request::StartTransfer { transfer_id });
                self.dispatcher
                    .store_outbound(req_id, PendingRequest::StartTransfer { peer, transfer_id });
                self.arm_activity_deadline();
                self.publish_snapshot();
            }
            Response::OfferDecision(FileOfferResponse::Reject { reason }) => {
                self.offer_deadline = None;
                tracing::info!(%peer, %transfer_id, %reason, "Peer rejected file offer");
                self.fail_active_session(format!("Offer rejected: {reason}"));
            }
            Response::Error { reason } => {
                self.fail_active_session(format!("Remote error: {reason}"));
            }
            _ => {
                self.fail_active_session("Unexpected response to OfferFile".into());
            }
        }
    }

    fn handle_start_ack_response(&mut self, transfer_id: Uuid, response: Response) {
        match response {
            Response::Ack {
                transfer_id: resp_tid,
            } if resp_tid == transfer_id => {
                if let Some(ActiveSession::Outgoing(outgoing)) = self.session.as_mut() {
                    if let Err(err) = outgoing.mark_start_acknowledged() {
                        self.fail_active_session(err.to_string());
                        return;
                    }
                    self.arm_activity_deadline();
                    self.publish_snapshot();
                }
            }
            Response::Error { reason } => {
                self.fail_active_session(format!("Remote error on StartTransfer: {reason}"));
            }
            _ => {
                self.fail_active_session("Unexpected response to StartTransfer".into());
            }
        }
    }

    fn handle_chunk_response(
        &mut self,
        transfer_id: Uuid,
        file_index: u32,
        chunk_index: u64,
        response: Response,
    ) {
        let chunk_resp = match response {
            Response::Chunk(chunk) => chunk,
            Response::Error { reason } => {
                self.fail_active_session(format!("Sender returned error: {reason}"));
                return;
            }
            _ => {
                self.fail_active_session("Unexpected response to GetChunk".into());
                return;
            }
        };

        if chunk_resp.transfer_id != transfer_id
            || chunk_resp.file_index != file_index
            || chunk_resp.chunk_index != chunk_index
        {
            self.fail_active_session("Received mismatched chunk metadata".into());
            return;
        }

        if !ChunkFile::verify_chunk(&chunk_resp.data, &chunk_resp.chunk_hash) {
            self.fail_active_session(format!("Chunk {chunk_index} failed BLAKE3 verification"));
            return;
        }

        let Some(ActiveSession::Incoming(incoming)) = self.session.as_ref() else {
            return;
        };
        let expected_file_hash = match incoming.entry(file_index) {
            Ok(entry) => entry.file_hash,
            Err(err) => {
                self.fail_active_session(err.to_string());
                return;
            }
        };
        let Some(chunker) = self
            .chunker
            .as_ref()
            .filter(|(idx, _)| *idx == file_index)
            .map(|(_, chunker)| chunker.clone())
        else {
            self.fail_active_session("Destination file writer is missing".into());
            return;
        };

        let Ok(chunk_len) = u64::try_from(chunk_resp.data.len()) else {
            self.fail_active_session("Chunk exceeds addressable byte length".into());
            return;
        };
        self.arm_activity_deadline();
        let io_tx = self.io_tx.clone();
        tokio::spawn(async move {
            let result = chunker
                .write_chunk_with_meta(chunk_index, &chunk_resp.data, &expected_file_hash)
                .await
                .map_err(|err| err.to_string());
            let _ = io_tx
                .send(IoEvent::ChunkWritten {
                    transfer_id,
                    file_index,
                    chunk_index,
                    chunk_len,
                    chunker,
                    result,
                })
                .await;
        });
    }

    fn handle_complete_ack_response(&mut self, transfer_id: Uuid, response: Response) {
        match response {
            Response::Ack {
                transfer_id: resp_tid,
            } if resp_tid == transfer_id => {
                if let Some(ActiveSession::Incoming(incoming)) = self.session.as_mut() {
                    if let Err(err) = incoming.mark_completed() {
                        self.fail_active_session(err.to_string());
                        return;
                    }
                    self.chunker = None;
                    self.reset_transient_offer_state();
                    tracing::info!(%transfer_id, "Incoming transfer completed and acknowledged");
                    self.set_info_notice("File received and verified");
                    self.publish_snapshot();
                }
            }
            Response::Error { reason } => {
                self.fail_active_session(format!("Sender rejected completion: {reason}"));
            }
            _ => {
                self.fail_active_session("Unexpected response to Complete".into());
            }
        }
    }
}
