//! Обработчики завершения фоновых дисковых, хэширующих и конфигурационных задач.

use super::*;
use crate::errors::PeerlyError;

impl CoreState {
    pub(super) fn handle_io_event(&mut self, event: IoEvent) {
        match event {
            IoEvent::BatchOfferPrepared {
                transfer_id,
                result,
            } => self.handle_io_batch_offer_prepared(transfer_id, result),
            IoEvent::TempPrepared(data) => self.handle_io_temp_prepared(*data),
            IoEvent::NextFilePrepared {
                transfer_id,
                file_index,
                chunker,
                result,
            } => self.handle_io_next_file_prepared(transfer_id, file_index, chunker, result),
            IoEvent::ChunkRead {
                transfer_id,
                file_index,
                chunk_index,
                channel,
                result,
            } => self.handle_io_chunk_read(transfer_id, file_index, chunk_index, channel, result),
            IoEvent::ChunkWritten {
                transfer_id,
                file_index,
                chunk_index,
                chunk_len,
                chunker,
                result,
            } => self.handle_io_chunk_written(
                transfer_id,
                file_index,
                chunk_index,
                chunk_len,
                chunker,
                result,
            ),
            IoEvent::TransferFinalized {
                transfer_id,
                file_index,
                chunker,
                result,
                corrupt_partial,
            } => self.handle_io_transfer_finalized(
                transfer_id,
                file_index,
                chunker,
                result,
                corrupt_partial,
            ),
            IoEvent::ConfigUpdated(data) => self.handle_io_config_updated(*data),
            IoEvent::HistorySaved(result) => {
                self.history_save_in_flight = false;
                if let Err(err) = result {
                    tracing::warn!(%err, "Failed to persist transfer history");
                }
                if let Some(next_entries) = self.pending_history_save.take() {
                    self.history = next_entries;
                    self.spawn_save_history();
                }
            }
            IoEvent::ExecutePunch {
                peer_id,
                candidates,
            } => self.dial_punch_candidates(peer_id, candidates),
            IoEvent::RetryTransferRequest {
                transfer_id,
                action,
            } => self.handle_io_retry_transfer_request(transfer_id, action),
        }
    }

    fn handle_io_retry_transfer_request(&mut self, transfer_id: Uuid, action: RetryAction) {
        let Some(session) = self.session.as_ref() else {
            return;
        };
        if session.transfer_id() != transfer_id
            || session.is_terminal()
            || session.is_reconnecting()
            || self.dispatcher.has_outbound_for(transfer_id)
        {
            return;
        }
        let peer_id = session.peer_id();
        if !self.swarm.is_connected(&peer_id) {
            self.enter_reconnecting_mode(peer_id, transfer_id, "Peer disconnected before retry");
            return;
        }
        tracing::info!(%peer_id, %transfer_id, ?action, "Retrying transfer protocol request");
        self.send_retry_request(peer_id, transfer_id, action);
    }

    fn handle_io_batch_offer_prepared(
        &mut self,
        transfer_id: Uuid,
        result: Result<PreparedBatch, String>,
    ) {
        let Some(ActiveSession::Outgoing(outgoing)) = self.session.as_mut() else {
            return;
        };
        if outgoing.transfer_id() != transfer_id || outgoing.is_terminal() {
            return;
        }

        let batch = match result {
            Ok(data) => data,
            Err(reason) => {
                self.fail_active_session(reason);
                return;
            }
        };

        let file_name = batch.root_label.clone();
        let file_size = batch.total_bytes;
        let file_hash = batch.batch_hash;
        if let Err(err) = outgoing.mark_batch_offer_sent(batch) {
            self.fail_active_session(err.to_string());
            return;
        }

        let peer_id = outgoing.peer_id();
        let entries = outgoing.offer_entries();
        let addresses = self.collect_dial_addresses(peer_id);

        let request = Request::OfferFile(FileOfferRequest {
            protocol_version: PROTOCOL_VERSION.into(),
            max_chunk_size: self.active_config.network.chunk_size,
            file_hash,
            transfer_id,
            file_name,
            file_size,
            entries,
        });

        let req_id = self
            .swarm
            .behaviour_mut()
            .messages
            .send_request_with_addresses(&peer_id, request, addresses);

        self.dispatcher.store_outbound(
            req_id,
            PendingRequest::OfferFile {
                peer: peer_id,
                transfer_id,
            },
        );
        self.arm_offer_deadline();
        self.publish_snapshot();
    }

    /// Освобождает подготовленный первый чанкер: удаляет свежий `.peerly_part`, но сохраняет докачку.
    fn cleanup_prepared_chunker(
        first_chunker: Option<(u32, ChunkFile)>,
        resume_states: &[FileResumeState],
    ) {
        let Some((idx, chunker)) = first_chunker else {
            return;
        };
        let is_fresh = usize::try_from(idx)
            .ok()
            .and_then(|i| resume_states.get(i))
            .is_some_and(|state| matches!(state, FileResumeState::Fresh));
        if is_fresh {
            Self::discard_temp_chunker(chunker);
        } else {
            Self::release_chunker_async(chunker);
        }
    }

    /// Отклоняет устаревшее предложение после завершения фоновой подготовки и освобождает первый чанкер.
    fn reject_stale_temp_prep(
        &mut self,
        offer: PendingOffer,
        reason: &str,
        first_chunker: Option<(u32, ChunkFile)>,
        resume_states: &[FileResumeState],
    ) {
        if offer.channel.is_open() {
            self.send_response(
                offer.channel,
                Response::OfferDecision(FileOfferResponse::Reject {
                    reason: reason.to_string(),
                }),
            );
        }
        Self::cleanup_prepared_chunker(first_chunker, resume_states);
    }

    fn handle_io_temp_prepared(&mut self, data: TempPreparedData) {
        let TempPreparedData {
            transfer_id,
            inbound_id,
            offer,
            destination_dir,
            chunk_size,
            first_chunker,
            resume_states,
            result,
            is_destination_exists,
        } = data;

        if self
            .pending_temp_prep
            .as_ref()
            .is_some_and(|(tid, id)| *tid == transfer_id && *id == inbound_id)
        {
            self.pending_temp_prep = None;
        }

        let Some(ActiveSession::Incoming(incoming)) = self.session.as_mut() else {
            self.reject_stale_temp_prep(
                offer,
                "Offer is no longer active",
                first_chunker,
                &resume_states,
            );
            return;
        };
        if incoming.transfer_id() != transfer_id || incoming.is_terminal() {
            self.reject_stale_temp_prep(
                offer,
                "Offer cancelled or timed out",
                first_chunker,
                &resume_states,
            );
            return;
        }

        if let Err(reason) = result {
            Self::cleanup_prepared_chunker(first_chunker, &resume_states);
            if is_destination_exists && offer.channel.is_open() {
                // Файл назначения занят и не совпадает по BLAKE3: предлагаем выбрать другую папку.
                self.chunker = None;
                self.pending_offer_id = Some(inbound_id);
                self.dispatcher.store_offer(inbound_id, offer);
                self.arm_offer_deadline();
                self.set_critical_notice(format!("{reason}. Choose another destination folder."));
                self.publish_snapshot();
                return;
            }

            if offer.channel.is_open() {
                self.send_response(
                    offer.channel,
                    Response::OfferDecision(FileOfferResponse::Reject {
                        reason: reason.clone(),
                    }),
                );
            }
            self.fail_active_session(reason);
            return;
        }

        if !offer.channel.is_open() {
            Self::cleanup_prepared_chunker(first_chunker, &resume_states);
            self.fail_active_session("Offer timed out before acceptance could be sent".into());
            return;
        }

        if let Err(err) = incoming.accept_with_resume(&destination_dir, chunk_size, &resume_states)
        {
            Self::cleanup_prepared_chunker(first_chunker, &resume_states);
            self.send_response(
                offer.channel,
                Response::OfferDecision(FileOfferResponse::Reject {
                    reason: err.to_string(),
                }),
            );
            self.fail_active_session(err.to_string());
            return;
        }

        let (skipped_files, resumed_files) = incoming.resume_counters();
        let resume_chunks = incoming.resume_chunks_payload();
        tracing::info!(
            %transfer_id,
            skipped_files,
            resumed_files,
            "Incoming transfer plan ready; sending Accept"
        );

        self.chunker = first_chunker;
        self.pending_offer_id = None;
        self.offer_deadline = None;
        self.arm_activity_deadline();
        self.send_response(
            offer.channel,
            Response::OfferDecision(FileOfferResponse::Accept {
                protocol_version: PROTOCOL_VERSION.into(),
                transfer_id,
                chunk_size,
                resume_chunks,
            }),
        );
        self.publish_snapshot();
    }

    fn handle_io_chunk_read(
        &mut self,
        transfer_id: Uuid,
        file_index: u32,
        chunk_index: u64,
        channel: ResponseChannel<Response>,
        result: Result<Vec<u8>, String>,
    ) {
        let Some(ActiveSession::Outgoing(outgoing)) = self.session.as_mut() else {
            self.send_response(
                channel,
                Response::Error {
                    reason: "Transfer is no longer active".into(),
                },
            );
            return;
        };

        if outgoing.transfer_id() != transfer_id || outgoing.is_terminal() {
            self.send_response(
                channel,
                Response::Error {
                    reason: "Transfer is no longer active".into(),
                },
            );
            return;
        }

        let data = match result {
            Ok(bytes) => bytes,
            Err(reason) => {
                self.send_response(
                    channel,
                    Response::Error {
                        reason: reason.clone(),
                    },
                );
                self.fail_active_session(reason);
                return;
            }
        };

        let Ok(chunk_len) = u64::try_from(data.len()) else {
            let reason = "Chunk exceeds addressable byte length".to_string();
            self.send_response(
                channel,
                Response::Error {
                    reason: reason.clone(),
                },
            );
            self.fail_active_session(reason);
            return;
        };
        if let Err(err) = outgoing.record_chunk_served_in_file(file_index, chunk_index, chunk_len) {
            self.send_response(
                channel,
                Response::Error {
                    reason: err.to_string(),
                },
            );
            self.fail_active_session(err.to_string());
            return;
        }

        let chunk_hash = *blake3::hash(&data).as_bytes();
        self.send_response(
            channel,
            Response::Chunk(ChunkResponse {
                transfer_id,
                chunk_hash,
                file_index,
                chunk_index,
                data,
            }),
        );
        self.arm_activity_deadline();
        self.publish_progress_snapshot(file_index == 0 && chunk_index == 0);
    }

    fn handle_io_chunk_written(
        &mut self,
        transfer_id: Uuid,
        file_index: u32,
        chunk_index: u64,
        chunk_len: u64,
        chunker: ChunkFile,
        result: Result<(), String>,
    ) {
        let Some(ActiveSession::Incoming(incoming)) = self.session.as_mut() else {
            Self::release_chunker_async(chunker);
            return;
        };
        if incoming.transfer_id() != transfer_id || incoming.is_terminal() {
            Self::release_chunker_async(chunker);
            return;
        }

        if let Err(reason) = result {
            self.fail_active_session(reason);
            return;
        }

        let next_step =
            match incoming.record_chunk_written_in_file(file_index, chunk_index, chunk_len) {
                Ok(next) => next,
                Err(err) => {
                    self.fail_active_session(err.to_string());
                    return;
                }
            };

        self.transient_retry_count = 0;
        let peer = incoming.peer_id();
        self.arm_activity_deadline();
        self.execute_incoming_step(transfer_id, peer, next_step);
        self.publish_progress_snapshot(
            matches!(next_step, IncomingStep::FinalizeFile { .. })
                || (file_index == 0 && chunk_index == 0),
        );
    }

    pub(super) fn spawn_finalize_transfer(&mut self, transfer_id: Uuid, file_index: u32) {
        let Some(chunker) = self
            .chunker
            .as_ref()
            .filter(|(idx, _)| *idx == file_index)
            .map(|(_, chunker)| chunker.clone())
        else {
            self.fail_active_session("Destination chunker is missing".into());
            return;
        };
        let Some(ActiveSession::Incoming(incoming)) = self.session.as_ref() else {
            return;
        };
        let expected_hash = match incoming.entry(file_index) {
            Ok(entry) => entry.file_hash,
            Err(err) => {
                self.fail_active_session(err.to_string());
                return;
            }
        };
        let io_tx = self.io_tx.clone();
        tokio::spawn(async move {
            let (result, corrupt_partial) = match chunker.complete_transfer(&expected_hash).await {
                Ok(()) => (Ok(()), false),
                Err(err) => {
                    let corrupt = matches!(
                        err,
                        PeerlyError::Storage(
                            Storage::HashMismatch { .. } | Storage::FileSizeMismatch { .. }
                        )
                    );
                    (Err(err.to_string()), corrupt)
                }
            };
            let _ = io_tx
                .send(IoEvent::TransferFinalized {
                    transfer_id,
                    file_index,
                    chunker,
                    result,
                    corrupt_partial,
                })
                .await;
        });
    }

    fn handle_io_transfer_finalized(
        &mut self,
        transfer_id: Uuid,
        file_index: u32,
        chunker: ChunkFile,
        result: Result<(), String>,
        corrupt_partial: bool,
    ) {
        let Some(ActiveSession::Incoming(incoming)) = self.session.as_mut() else {
            Self::release_chunker_async(chunker);
            return;
        };
        if incoming.transfer_id() != transfer_id || incoming.is_terminal() {
            Self::release_chunker_async(chunker);
            return;
        }

        if let Err(reason) = result {
            // Битый `.peerly_part` с несовпавшим размером/хэшем удаляем, чтобы при повторе скачать заново.
            if corrupt_partial {
                Self::discard_temp_chunker(chunker);
                self.chunker = None;
            }
            self.fail_active_session(reason);
            return;
        }

        let next_file = match incoming.mark_file_completed(file_index) {
            Ok(next) => next,
            Err(err) => {
                self.fail_active_session(err.to_string());
                return;
            }
        };

        if let Some(NextIncomingFile {
            file_index: next_idx,
            dest_path: next_dest_path,
            file_size: next_size,
            chunk_size,
            truncate,
        }) = next_file
        {
            let next_chunker = match ChunkFile::new(next_dest_path, next_size, chunk_size) {
                Ok(c) => c,
                Err(err) => {
                    self.fail_active_session(err.to_string());
                    return;
                }
            };
            self.chunker = Some((next_idx, next_chunker.clone()));
            self.arm_activity_deadline();
            let io_tx = self.io_tx.clone();
            tokio::spawn(async move {
                let prep = next_chunker
                    .prepare_temp_mode(truncate)
                    .await
                    .map_err(|e| e.to_string());
                let _ = io_tx
                    .send(IoEvent::NextFilePrepared {
                        transfer_id,
                        file_index: next_idx,
                        chunker: next_chunker,
                        result: prep,
                    })
                    .await;
            });
            self.publish_snapshot();
            return;
        }

        self.chunker = None;
        let peer = incoming.peer_id();
        self.send_retry_request(peer, transfer_id, RetryAction::Complete);
        self.publish_snapshot();
    }

    fn handle_io_next_file_prepared(
        &mut self,
        transfer_id: Uuid,
        file_index: u32,
        chunker: ChunkFile,
        result: Result<(), String>,
    ) {
        let Some(ActiveSession::Incoming(incoming)) = self.session.as_ref() else {
            Self::release_chunker_async(chunker);
            return;
        };
        if incoming.transfer_id() != transfer_id || incoming.is_terminal() {
            Self::release_chunker_async(chunker);
            return;
        }

        if let Err(reason) = result {
            Self::discard_temp_chunker(chunker);
            self.fail_active_session(reason);
            return;
        }

        let peer = incoming.peer_id();
        let is_reconnecting = incoming.is_reconnecting();
        let next_chunk = incoming.next_chunk_index();
        let step = match incoming.entry(file_index) {
            Ok(entry) if next_chunk >= entry.total_chunks => {
                IncomingStep::FinalizeFile { file_index }
            }
            Ok(_) => IncomingStep::RequestChunk {
                file_index,
                chunk_index: next_chunk,
            },
            Err(err) => {
                self.fail_active_session(err.to_string());
                return;
            }
        };

        self.chunker = Some((file_index, chunker));
        self.arm_activity_deadline();
        if !is_reconnecting {
            self.execute_incoming_step(transfer_id, peer, step);
        }
        self.publish_snapshot();
    }

    fn handle_io_config_updated(&mut self, data: ConfigUpdatedData) {
        self.config_save_in_flight = false;
        self.in_flight_config = None;
        self.config_store = Some(data.store);
        self.settings_save_seq = self.settings_save_seq.wrapping_add(1);
        let prev_connect = self.active_config.network.connect_to.clone();
        let prev_sig_url = self.active_config.network.signaling_url.clone();
        let prev_allow_insecure = self.active_config.network.allow_insecure_ws;
        match data.result {
            Ok(()) => {
                self.active_config = data.saved.clone();
                self.default_download_dir =
                    resolve_effective_download_dir(&data.saved, &self.app_dir);
                self.apply_history_limit();
                self.clear_notice();
                if data.saved.network.connect_to != prev_connect
                    && let Some(raw_addr) = data.saved.network.connect_to.as_deref()
                    && let Ok(addr) = raw_addr.parse::<Multiaddr>()
                    && let Err(err) = self.swarm.dial(addr)
                {
                    self.set_critical_notice(format!("Dial failed: {err}"));
                }
                if data.saved.network.signaling_url != prev_sig_url
                    || data.saved.network.allow_insecure_ws != prev_allow_insecure
                {
                    // Сбрасываем сетевые наблюдения от прежнего signaling-сервера.
                    self.observed_public_ip = None;
                    self.udp_port_preserved = None;
                    self.recompute_nat_status();
                    self.push_signaling_candidates();
                    if let Err(err) = self.signaling_tx.try_send(SignalingCommand::Configure {
                        url: data.saved.network.signaling_url,
                        allow_insecure_ws: data.saved.network.allow_insecure_ws,
                    }) {
                        tracing::warn!(%err, "Failed to deliver signaling configuration update");
                    }
                }
            }
            Err(reason) => {
                self.set_critical_notice(reason);
            }
        }
        self.publish_snapshot();

        if let Some(queued) = self.pending_config_update.take() {
            self.handle_cmd_update_config(queued);
        }
    }
}
