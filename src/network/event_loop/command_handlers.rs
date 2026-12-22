//! Обработчики команд интерфейса (`AppCommand`) и событий клиента signaling.

use super::*;
use std::sync::Arc;

impl CoreState {
    pub(super) fn dial_punch_candidates(&mut self, peer_id: PeerId, candidates: Vec<Multiaddr>) {
        if peer_id == *self.swarm.local_peer_id() {
            return;
        }

        let clean_candidates: Vec<Multiaddr> = candidates
            .into_iter()
            .filter(|addr| !addr.iter().any(|p| matches!(p, Protocol::P2pCircuit)))
            .collect();

        if clean_candidates.is_empty() {
            self.set_critical_notice(format!(
                "Peer {peer_id} provided no direct reachable candidates"
            ));
            self.publish_snapshot();
            return;
        }

        self.signaling_peers
            .insert(peer_id, clean_candidates.clone());

        if self.swarm.is_connected(&peer_id) {
            self.publish_snapshot();
            return;
        }

        let dial_addrs: Vec<Multiaddr> = clean_candidates
            .into_iter()
            .filter_map(|addr| {
                let full_addr = if matches!(addr.iter().last(), Some(Protocol::P2p(_))) {
                    addr
                } else {
                    addr.with(Protocol::P2p(peer_id))
                };
                validate_direct_peer_address(&full_addr)
                    .ok()
                    .map(|()| full_addr)
            })
            .collect();

        if dial_addrs.is_empty() {
            self.set_critical_notice(format!(
                "Peer {peer_id} provided no valid direct candidates"
            ));
            self.publish_snapshot();
            return;
        }

        let opts = DialOpts::peer_id(peer_id).addresses(dial_addrs).build();
        match self.swarm.dial(opts) {
            Ok(()) | Err(DialError::DialPeerConditionFalse(_)) => {}
            Err(err) => {
                self.set_critical_notice(format!("Direct dial after signaling failed: {err}"));
            }
        }
        self.publish_snapshot();
    }

    /// Обрабатывает команду интерфейса; возвращает `true`, если цикл нужно завершить.
    pub(super) fn handle_command(&mut self, command: AppCommand) -> bool {
        match command {
            #[cfg(test)]
            AppCommand::OfferFile {
                peer_id,
                source_path,
            } => self.handle_cmd_offer_paths(peer_id, vec![source_path]),
            AppCommand::OfferPaths {
                peer_id,
                source_paths,
            } => self.handle_cmd_offer_paths(peer_id, source_paths),
            AppCommand::AcceptOffer {
                transfer_id,
                destination_dir,
            } => self.handle_cmd_accept_offer(transfer_id, destination_dir),
            AppCommand::RejectOffer {
                transfer_id,
                reason,
            } => self.handle_cmd_reject_offer(transfer_id, reason),
            AppCommand::CancelTransfer { transfer_id } => self.handle_cmd_cancel(transfer_id),
            AppCommand::DismissTransfer => {
                if self
                    .session
                    .as_ref()
                    .is_some_and(ActiveSession::is_terminal)
                {
                    self.session = None;
                    self.clear_notice();
                    self.publish_snapshot();
                }
            }
            AppCommand::ConnectPeer { address } => {
                if let Err(err) = validate_direct_peer_address(&address) {
                    self.set_critical_notice(err.to_string());
                    self.publish_snapshot();
                    return false;
                }
                if let Some(Protocol::P2p(peer_id)) = address.iter().last() {
                    self.remember_peer_addr(peer_id, address.clone());
                }
                tracing::info!(%address, "Dialing peer manually");
                if let Err(err) = self.swarm.dial(address) {
                    self.set_critical_notice(format!("Dial failed: {err}"));
                    self.publish_snapshot();
                }
            }
            AppCommand::ConnectByCode { code } => match signaling_proto::normalize_code(&code) {
                Ok(normalized) => {
                    if self
                        .signaling_tx
                        .try_send(SignalingCommand::LookupAndPunch {
                            target_code: normalized,
                        })
                        .is_err()
                    {
                        self.set_critical_notice("Signaling client queue is unavailable");
                        self.publish_snapshot();
                    }
                }
                Err(err) => {
                    self.set_critical_notice(err.to_string());
                    self.publish_snapshot();
                }
            },
            AppCommand::UpdateSettings(draft) => {
                match build_updated_config(self.latest_config(), &draft) {
                    Ok(cfg) => self.handle_cmd_update_config(cfg),
                    Err(err) => {
                        self.settings_save_seq = self.settings_save_seq.wrapping_add(1);
                        self.set_critical_notice(err.to_string());
                        self.publish_snapshot();
                    }
                }
            }
            AppCommand::AddContact(entry) => {
                let mut next = self.latest_config().clone();
                next.contacts.push(entry);
                self.handle_cmd_update_config(next);
            }
            AppCommand::RemoveContact { peer_id } => {
                let mut next = self.latest_config().clone();
                next.contacts.retain(|c| c.peer_id != peer_id);
                self.handle_cmd_update_config(next);
            }
            AppCommand::SetTheme(theme_name) => {
                let mut next = self.latest_config().clone();
                next.general.theme = Some(theme_name);
                self.handle_cmd_update_config(next);
            }
            AppCommand::SetLocale(locale_name) => {
                let mut next = self.latest_config().clone();
                next.general.locale = Some(locale_name);
                self.handle_cmd_update_config(next);
            }
            AppCommand::ClearHistory => {
                self.history.clear();
                self.spawn_save_history();
                self.set_info_notice("Transfer history cleared");
                self.publish_snapshot();
            }
            AppCommand::Shutdown => {
                return true;
            }
        }
        false
    }

    /// Возвращает самое свежее состояние конфигурации с учётом ещё сохраняемого и отложенного обновлений.
    fn latest_config(&self) -> &Config {
        self.pending_config_update
            .as_ref()
            .or(self.in_flight_config.as_ref())
            .unwrap_or(&self.active_config)
    }

    pub(super) fn handle_cmd_update_config(&mut self, next: Config) {
        if let Err(err) = next.validate() {
            self.settings_save_seq = self.settings_save_seq.wrapping_add(1);
            self.set_critical_notice(err.to_string());
            self.publish_snapshot();
            return;
        }

        if self.config_save_in_flight {
            self.pending_config_update = Some(next);
            return;
        }

        let Some(mut store) = self.config_store.take() else {
            // Автономный режим без ConfigStore (например, упрощённые unit-тесты):
            self.active_config = next.clone();
            self.default_download_dir = resolve_effective_download_dir(&next, &self.app_dir);
            self.apply_history_limit();
            self.settings_save_seq = self.settings_save_seq.wrapping_add(1);
            self.publish_snapshot();
            return;
        };

        self.config_save_in_flight = true;
        self.in_flight_config = Some(next.clone());
        let io_tx = self.io_tx.clone();
        tokio::spawn(async move {
            let result = store
                .update(next.clone())
                .await
                .map_err(|err| err.to_string());
            let _ = io_tx
                .send(IoEvent::ConfigUpdated(Box::new(ConfigUpdatedData {
                    store,
                    saved: next,
                    result,
                })))
                .await;
        });
    }

    fn handle_cmd_offer_paths(&mut self, peer_id: PeerId, source_paths: Vec<PathBuf>) {
        if !ActiveSession::can_start_new(&self.session) {
            self.set_critical_notice("Another file transfer is already active");
            self.publish_snapshot();
            return;
        }

        let peer_known = self.swarm.is_connected(&peer_id)
            || self.catalog.peers().contains_key(&peer_id)
            || self.signaling_peers.contains_key(&peer_id);
        if !peer_known {
            self.set_critical_notice(format!("Peer {peer_id} is not reachable"));
            self.publish_snapshot();
            return;
        }

        let Some(first_path) = source_paths.first().cloned() else {
            self.set_critical_notice("No files or folders selected");
            self.publish_snapshot();
            return;
        };

        let first_name = first_path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("transfer")
            .to_string();
        let preview_label = if source_paths.len() > 1 {
            format!("{first_name} (+{})", source_paths.len() - 1)
        } else {
            first_name
        };

        let transfer_id = Uuid::new_v4();
        tracing::info!(
            %peer_id,
            %transfer_id,
            item_count = source_paths.len(),
            label = %preview_label,
            "Preparing outgoing transfer offer"
        );
        self.chunker = None;
        self.reset_transient_offer_state();
        self.clear_notice();
        self.session = Some(ActiveSession::Outgoing(OutgoingSession::new_preparing(
            transfer_id,
            peer_id,
            first_path,
            preview_label,
        )));
        self.publish_snapshot();

        let io_tx = self.io_tx.clone();
        tokio::spawn(async move {
            let result = collect_and_hash_sources(source_paths)
                .await
                .map_err(|err| err.to_string());
            let _ = io_tx
                .send(IoEvent::BatchOfferPrepared {
                    transfer_id,
                    result,
                })
                .await;
        });
    }

    fn handle_cmd_accept_offer(&mut self, transfer_id: Uuid, destination_dir: PathBuf) {
        let Some(ActiveSession::Incoming(incoming)) = self.session.as_ref() else {
            self.set_critical_notice("No pending offer to accept");
            self.publish_snapshot();
            return;
        };

        if incoming.transfer_id() != transfer_id || incoming.to_pending_offer_view().is_none() {
            self.set_critical_notice("Offer is no longer waiting for a decision");
            self.publish_snapshot();
            return;
        }

        let Some(inbound_id) = self.pending_offer_id.take() else {
            self.set_critical_notice("Offer preparation is already in progress");
            self.publish_snapshot();
            return;
        };
        let Some(offer) = self.dispatcher.take_offer(&inbound_id) else {
            self.fail_active_session("Offer channel expired".into());
            return;
        };
        if !offer.channel.is_open() {
            self.fail_active_session("Offer timed out waiting for user decision".into());
            return;
        }

        let local_max_chunk = self.active_config.network.chunk_size;
        let chunk_size = match negotiate_chunk_size(self.pending_offered_max_chunk, local_max_chunk)
        {
            Ok(size) => size,
            Err(err) => {
                self.send_response(
                    offer.channel,
                    Response::OfferDecision(FileOfferResponse::Reject {
                        reason: err.to_string(),
                    }),
                );
                self.fail_active_session(err.to_string());
                return;
            }
        };

        let entry_specs: Arc<[(String, u64, [u8; 32])]> = if offer.offer.entries.is_empty() {
            Arc::from([(
                offer.offer.file_name.clone(),
                offer.offer.file_size,
                offer.offer.file_hash,
            )])
        } else {
            offer
                .offer
                .entries
                .iter()
                .map(|e| (e.relative_path.clone(), e.file_size, e.file_hash))
                .collect::<Vec<_>>()
                .into()
        };

        self.chunker = None;
        self.pending_temp_prep = Some((transfer_id, inbound_id));
        tracing::info!(
            %transfer_id,
            chunk_size,
            file_count = entry_specs.len(),
            destination = %destination_dir.display(),
            "Accepting incoming offer and planning resume/skip states"
        );
        let io_tx = self.io_tx.clone();
        tokio::spawn(async move {
            let plan_res = plan_destination_resume(
                destination_dir.clone(),
                Arc::clone(&entry_specs),
                chunk_size,
            )
            .await;

            let (first_chunker, resume_states, prep) = match plan_res {
                Ok(states) => {
                    let first_pending = states
                        .iter()
                        .position(|s| !matches!(s, FileResumeState::SkipVerified));
                    match first_pending {
                        Some(idx) => {
                            let (ref rel_path, file_size, _) = entry_specs[idx];
                            let truncate = matches!(states[idx], FileResumeState::Fresh);
                            let idx_res = u32::try_from(idx).map_err(|_| {
                                crate::errors::PeerlyError::Storage(Storage::TooManyFiles {
                                    count: idx + 1,
                                })
                            });
                            match idx_res.and_then(|idx_u32| {
                                resolve_destination_path(&destination_dir, rel_path)
                                    .and_then(|dest| ChunkFile::new(dest, file_size, chunk_size))
                                    .map(|chunker| (idx_u32, chunker))
                            }) {
                                Ok((idx_u32, chunker)) => {
                                    match chunker.prepare_temp_mode(truncate).await {
                                        Ok(()) => (Some((idx_u32, chunker)), states, Ok(())),
                                        Err(err) => (None, states, Err(err)),
                                    }
                                }
                                Err(err) => (None, states, Err(err)),
                            }
                        }
                        None => (None, states, Ok(())),
                    }
                }
                Err(err) => (None, Vec::new(), Err(err)),
            };

            let is_destination_exists = matches!(
                prep,
                Err(crate::errors::PeerlyError::Storage(
                    Storage::DestinationExists { .. }
                ))
            );
            let result = prep.map_err(|err| err.to_string());
            let _ = io_tx
                .send(IoEvent::TempPrepared(Box::new(TempPreparedData {
                    transfer_id,
                    inbound_id,
                    offer,
                    destination_dir,
                    chunk_size,
                    first_chunker,
                    resume_states,
                    result,
                    is_destination_exists,
                })))
                .await;
        });
    }

    fn handle_cmd_reject_offer(&mut self, transfer_id: Uuid, reason: String) {
        let can_reject = matches!(
            self.session.as_ref(),
            Some(ActiveSession::Incoming(incoming))
                if incoming.transfer_id() == transfer_id && incoming.to_pending_offer_view().is_some()
        );
        if !can_reject {
            return;
        }

        tracing::info!(%transfer_id, "Cancelling active transfer by local user request");
        if let Some(inbound_id) = self.pending_offer_id.take()
            && let Some(offer) = self.dispatcher.take_offer(&inbound_id)
        {
            self.send_response(
                offer.channel,
                Response::OfferDecision(FileOfferResponse::Reject { reason }),
            );
        }

        if let Some(ActiveSession::Incoming(incoming)) = self.session.as_mut() {
            incoming.mark_cancelled();
        }
        self.chunker = None;
        self.reset_transient_offer_state();
        self.set_info_notice("Offer rejected");
        self.publish_snapshot();
    }

    fn handle_cmd_cancel(&mut self, transfer_id: Uuid) {
        let Some(session) = self.session.as_ref() else {
            return;
        };
        if session.transfer_id() != transfer_id || session.is_terminal() {
            return;
        }
        let peer_id = session.peer_id();

        tracing::info!(%transfer_id, "Cancelling active transfer by local user request");
        if let Some(inbound_id) = self.pending_offer_id.take()
            && let Some(offer) = self.dispatcher.take_offer(&inbound_id)
        {
            self.send_response(
                offer.channel,
                Response::OfferDecision(FileOfferResponse::Reject {
                    reason: "Cancelled by user".into(),
                }),
            );
        } else if self
            .pending_temp_prep
            .as_ref()
            .is_some_and(|(tid, _)| *tid == transfer_id)
        {
            // Фоновая подготовка файла завершится и закроет канал Reject через handle_io_temp_prepared.
            self.pending_temp_prep = None;
        } else {
            self.send_cancel_request(peer_id, transfer_id, "Cancelled by user");
        }

        if let Some(session) = self.session.as_mut() {
            session.cancel();
        }
        self.set_info_notice("Transfer cancelled");
        self.discard_incoming_temp_if_needed();
        self.reset_transient_offer_state();
        self.publish_snapshot();
    }

    pub(super) fn handle_signaling_event(&mut self, event: SignalingEvent) {
        match event {
            SignalingEvent::StatusChanged(status) => {
                self.signaling_status = status;
                self.publish_snapshot();
            }
            SignalingEvent::ObservedPublicIp(ip) => {
                if !signaling::is_public_ip(ip) {
                    tracing::debug!(%ip, "Ignoring non-public observed IP from signaling");
                    return;
                }
                if self.observed_public_ip != Some(ip) {
                    tracing::info!(%ip, "Observed public IP updated from signaling");
                    self.observed_public_ip = Some(ip);
                    self.recompute_nat_status();
                    self.push_signaling_candidates();
                    self.publish_snapshot();
                }
            }
            SignalingEvent::UdpProbeResult(observation) => {
                let ip = observation.observed_addr.ip();
                let next_ip = signaling::is_public_ip(ip).then_some(ip);
                let ip_changed = next_ip.is_some() && self.observed_public_ip != next_ip;
                let nat_changed = self.udp_port_preserved != Some(observation.port_preserved);
                if ip_changed || nat_changed {
                    tracing::info!(
                        observed_addr = %observation.observed_addr,
                        port_preserved = observation.port_preserved,
                        public = next_ip.is_some(),
                        "UDP echo probe result applied"
                    );
                    if let Some(valid_ip) = next_ip {
                        self.observed_public_ip = Some(valid_ip);
                    }
                    self.udp_port_preserved = Some(observation.port_preserved);
                    self.recompute_nat_status();
                    self.push_signaling_candidates();
                    self.publish_snapshot();
                }
            }
            SignalingEvent::PunchRequested {
                peer_id,
                candidates,
                start_after,
            } => {
                if start_after.is_zero() {
                    self.dial_punch_candidates(peer_id, candidates);
                } else {
                    let io_tx = self.io_tx.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(start_after).await;
                        let _ = io_tx
                            .send(IoEvent::ExecutePunch {
                                peer_id,
                                candidates,
                            })
                            .await;
                    });
                }
            }
            SignalingEvent::Notice(msg) => {
                self.set_critical_notice(msg);
                self.publish_snapshot();
            }
        }
    }
}
