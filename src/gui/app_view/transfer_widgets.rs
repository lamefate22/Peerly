//! Карточка активной передачи, входящий запрос и дерево/отчёт файлов.

use super::components::*;
use super::*;
use crate::storage::resolver;

impl PeerlyView {
    /// Отрисовывает модальное окно входящего предложения обмена файлами.
    pub(super) fn render_pending_offer(
        &self,
        offer: &PendingOfferView,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        let transfer_id = offer.transfer_id;
        let destination_dir = self.selected_download_dir.clone();
        let reject_reason = locale.reject_reason_default.to_string();
        let peer_id_str = offer.peer_id.to_string();
        let sender_text = self.format_peer_label(&peer_id_str);

        let accept_variant = tinted_button_variant(cx, theme.success, 0.30, 0.40);
        let reject_variant = tinted_button_variant(cx, theme.danger, 0.30, 0.40);

        let modal = modal_card_container(theme.popover, theme.border)
            .child(
                h_flex()
                    .h(px(MODAL_HEADER_HEIGHT))
                    .items_center()
                    .gap_2()
                    .child(
                        Icon::new(IconName::CloudDownload)
                            .with_size(px(MODAL_HEADER_ICON_SIZE))
                            .text_color(theme.success),
                    )
                    .child(
                        div()
                            .text_base()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(theme.foreground)
                            .child(locale.incoming_heading.clone()),
                    ),
            )
            .child(
                v_flex()
                    .gap_2()
                    .p_3()
                    .rounded(px(INNER_BOX_RADIUS))
                    .bg(theme.muted)
                    .border_1()
                    .border_color(theme.border)
                    .text_xs()
                    .text_color(theme.secondary_foreground)
                    .child(format!("{}: {}", locale.sender_label, sender_text))
                    .child(format!(
                        "{}: {} · {}: {}",
                        locale.offer_files_count_label,
                        offer.entries.len().max(1),
                        locale.size_label,
                        format_offer_size(offer.file_size, locale)
                    )),
            )
            .child(
                h_flex()
                    .gap_3()
                    .items_center()
                    .min_w_0()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .overflow_hidden()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(format!(
                                "{}: {}",
                                locale.destination_dir_label,
                                self.selected_download_dir.display()
                            )),
                    )
                    .child(
                        div().flex_shrink_0().child(
                            Button::new("choose-dest-dir")
                                .secondary()
                                .small()
                                .rounded(px(999.))
                                .icon(IconName::FolderOpen)
                                .label(locale.change_folder_button.clone())
                                .on_click(cx.listener(|this, _, _, cx| {
                                    this.pick_destination_folder(cx);
                                })),
                        ),
                    ),
            )
            .child(
                h_flex()
                    .justify_between()
                    .items_center()
                    .gap_2()
                    .pt_2()
                    .child(
                        h_flex()
                            .items_center()
                            .gap_2()
                            .child(
                                Button::new("accept-offer")
                                    .custom(accept_variant)
                                    .rounded(px(999.))
                                    .icon(IconName::Check)
                                    .label(locale.accept_button.clone())
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        this.offer_files_open = false;
                                        this.send_command(
                                            AppCommand::AcceptOffer {
                                                transfer_id,
                                                destination_dir: destination_dir.clone(),
                                            },
                                            cx,
                                        );
                                    })),
                            )
                            .child(
                                Button::new("reject-offer")
                                    .custom(reject_variant)
                                    .rounded(px(999.))
                                    .icon(IconName::Close)
                                    .label(locale.reject_button.clone())
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        this.offer_files_open = false;
                                        this.send_command(
                                            AppCommand::RejectOffer {
                                                transfer_id,
                                                reason: reject_reason.clone(),
                                            },
                                            cx,
                                        );
                                    })),
                            ),
                    )
                    .child(
                        Button::new("open-offer-files")
                            .secondary()
                            .rounded(px(999.))
                            .icon(IconName::Files)
                            .label(format!(
                                "{} ({})",
                                locale.offer_files_button,
                                offer.entries.len().max(1)
                            ))
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.offer_files_open = true;
                                cx.notify();
                            })),
                    ),
            );

        modal_backdrop_container("incoming-offer-backdrop")
            .on_mouse_down(MouseButton::Left, |_, _, cx| {
                cx.stop_propagation();
            })
            .child(modal)
            .into_any_element()
    }

    /// Отрисовывает модальное окно полного дерева файлов входящего предложения.
    pub(super) fn render_offer_files_modal(
        &self,
        offer: &PendingOfferView,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let fallback_tree;
        let expected_count = offer.entries.len().max(1);
        let tree = match self.cached_offer_tree.as_ref() {
            Some((id, size, count, cached))
                if *id == offer.transfer_id
                    && *size == offer.file_size
                    && *count == expected_count =>
            {
                cached
            }
            _ => {
                fallback_tree = if offer.entries.is_empty() {
                    build_offer_file_tree(&[(offer.file_name.as_str(), offer.file_size)])
                } else {
                    let pairs: Vec<(&str, u64)> = offer
                        .entries
                        .iter()
                        .map(|e| (e.relative_path.as_str(), e.file_size))
                        .collect();
                    build_offer_file_tree(&pairs)
                };
                &fallback_tree
            }
        };
        let mut rows_col = v_flex().gap_1().min_w_0();
        for (idx, row) in tree.rows.iter().enumerate() {
            rows_col = rows_col.child(self.render_offer_tree_row(idx, row, cx));
        }

        let theme = cx.theme();
        let locale = self.locale();
        let total_badge = format!(
            "{}: {}",
            locale.offer_total_size_label,
            format_offer_size(tree.total_bytes, locale)
        );
        let files_count_text = format!("{}: {}", locale.offer_files_count_label, tree.total_files);
        let folders_count_text = format!(
            "{}: {}",
            locale.offer_folders_count_label, tree.total_folders
        );

        let modal = modal_card_container(theme.popover, theme.border)
            .child(modal_header(
                Some((IconName::Files, theme.colors.cyan)),
                locale.offer_files_heading.clone(),
                theme.foreground,
                Button::new("close-offer-files-x")
                    .ghost()
                    .small()
                    .icon(IconName::Close)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.offer_files_open = false;
                        cx.notify();
                    })),
            ))
            .child(
                div()
                    .id("offer-files-scroll")
                    .flex_1()
                    .min_h(px(220.))
                    .overflow_y_scroll()
                    .p_3()
                    .rounded(px(INNER_BOX_RADIUS))
                    .bg(theme.muted)
                    .border_1()
                    .border_color(theme.border)
                    .child(rows_col),
            )
            .child(
                h_flex()
                    .justify_between()
                    .items_center()
                    .gap_3()
                    .pt_2()
                    .text_xs()
                    .text_color(theme.muted_foreground)
                    .child(files_count_text)
                    .child(total_badge)
                    .child(folders_count_text),
            );

        modal_backdrop_container("offer-files-backdrop")
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.offer_files_open = false;
                    cx.notify();
                }),
            )
            .child(modal)
            .into_any_element()
    }

    fn render_offer_tree_row(
        &self,
        idx: usize,
        row: &OfferTreeRow,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let name_row = render_tree_name_row(
            row,
            theme.warning,
            theme.muted_foreground,
            theme.border,
            theme.foreground,
        );

        h_flex()
            .id(("offer-tree-row", idx))
            .items_center()
            .justify_between()
            .gap_3()
            .min_w_0()
            .px_2()
            .py_1p5()
            .rounded(px(6.))
            .hover(|style| style.bg(theme.colors.list_hover))
            .child(name_row)
            .child(
                div()
                    .flex_shrink_0()
                    .text_xs()
                    .text_color(theme.muted_foreground)
                    .child(format_bytes(row.size, self.locale())),
            )
            .into_any_element()
    }

    /// Отрисовывает модальную карточку активной, завершённой или ошибочной передачи.
    pub(super) fn render_transfer_card(
        &self,
        transfer: &TransferStatusView,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        let progress_percent = compute_progress_percent(transfer);
        let transfer_id = transfer.transfer_id;
        let is_outgoing = transfer.direction == TransferDirection::Outgoing;
        let is_terminal = transfer.stage.is_terminal();
        let file_count = transfer.entries.len().max(1);

        let cancel_variant = tinted_button_variant(cx, theme.danger, 0.30, 0.40);

        let heading_text = match &transfer.stage {
            TransferStage::Preparing | TransferStage::WaitingDecision => {
                format!(
                    "{} ({file_count}) {}",
                    locale.transfer_offered_prefix, locale.transfer_files_word
                )
            }
            TransferStage::Starting
            | TransferStage::Transferring
            | TransferStage::Reconnecting
            | TransferStage::Verifying => {
                let verb = if is_outgoing {
                    &locale.transfer_sending_prefix
                } else {
                    &locale.transfer_receiving_prefix
                };
                format!("{verb} ({file_count}) {}...", locale.transfer_files_word)
            }
            TransferStage::Completed => {
                let verb = if is_outgoing {
                    &locale.transfer_sent_prefix
                } else {
                    &locale.transfer_received_prefix
                };
                format!("{verb} ({file_count}) {}", locale.transfer_files_word)
            }
            TransferStage::Cancelled | TransferStage::Failed(_) => {
                let verb = if is_outgoing {
                    &locale.transfer_sent_prefix
                } else {
                    &locale.transfer_received_prefix
                };
                format!("{verb} 0 {}", locale.transfer_files_word)
            }
        };

        let mut header_actions = h_flex().items_center().gap_2().flex_shrink_0();
        if transfer.stage == TransferStage::Completed && !is_outgoing {
            header_actions = header_actions.child(
                Button::new("open-transfer-report")
                    .secondary()
                    .small()
                    .rounded(px(999.))
                    .icon(IconName::Files)
                    .label(locale.transfer_report_button.clone())
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.close_all_overlays();
                        this.transfer_report_open = true;
                        cx.notify();
                    })),
            );
        }
        let main_action_button = if is_terminal {
            Button::new("dismiss-transfer")
                .secondary()
                .small()
                .rounded(px(999.))
                .icon(IconName::Close)
                .label(locale.dismiss_button.clone())
                .on_click(cx.listener(|this, _, _, cx| {
                    this.transfer_report_open = false;
                    this.send_command(AppCommand::DismissTransfer, cx);
                }))
        } else {
            Button::new("cancel-transfer")
                .custom(cancel_variant)
                .small()
                .rounded(px(999.))
                .icon(IconName::Close)
                .label(locale.cancel_button.clone())
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.send_command(AppCommand::CancelTransfer { transfer_id }, cx);
                }))
        };
        header_actions = header_actions.child(main_action_button);

        // Полоска состояния: серый фон с бегущим синим ожиданием, зелёный прогресс/успех или красный при ошибке/отмене.
        let bar_height = px(14.);
        let track_bg = theme.muted_foreground.opacity(0.25);
        let progress_bar: AnyElement = match &transfer.stage {
            TransferStage::Preparing
            | TransferStage::WaitingDecision
            | TransferStage::Reconnecting => {
                let pulse_color = if transfer.stage == TransferStage::Reconnecting {
                    theme.warning
                } else {
                    theme.colors.blue
                };
                let reduce_motion = cx.reduce_motion();

                let mut pulse = h_flex()
                    .id("waiting-shimmer-pulse")
                    .absolute()
                    .top_0()
                    .bottom_0()
                    .w(relative(0.38))
                    .rounded(px(999.))
                    .overflow_hidden()
                    .child(div().w(relative(0.5)).h_full().bg(linear_gradient(
                        90.,
                        linear_color_stop(pulse_color.opacity(0.0), 0.),
                        linear_color_stop(pulse_color.opacity(0.85), 1.),
                    )))
                    .child(div().w(relative(0.5)).h_full().bg(linear_gradient(
                        90.,
                        linear_color_stop(pulse_color.opacity(0.85), 0.),
                        linear_color_stop(pulse_color.opacity(0.0), 1.),
                    )));

                if reduce_motion {
                    pulse = pulse.left(relative(0.31));
                }

                let pulse_el = if reduce_motion {
                    pulse.into_any_element()
                } else {
                    pulse
                        .with_animation(
                            "transfer-waiting-sweep",
                            Animation::new(Duration::from_secs(2)).repeat(),
                            |this, delta| {
                                let pos = -0.38 + 1.38 * ease_in_out(delta);
                                this.left(relative(pos))
                            },
                        )
                        .into_any_element()
                };

                div()
                    .id(("transfer-waiting-bar", transfer_id.as_u128() as u64))
                    .relative()
                    .w_full()
                    .h(bar_height)
                    .rounded(px(999.))
                    .bg(track_bg)
                    .overflow_hidden()
                    .child(pulse_el)
                    .into_any_element()
            }
            TransferStage::Starting | TransferStage::Transferring | TransferStage::Verifying => {
                let ratio = (progress_percent / 100.0).clamp(0.0, 1.0);
                div()
                    .w_full()
                    .h(bar_height)
                    .rounded(px(999.))
                    .bg(track_bg)
                    .overflow_hidden()
                    .child(
                        div()
                            .h_full()
                            .w(relative(ratio))
                            .rounded(px(999.))
                            .bg(theme.success),
                    )
                    .into_any_element()
            }
            TransferStage::Completed => div()
                .w_full()
                .h(bar_height)
                .rounded(px(999.))
                .bg(theme.success)
                .into_any_element(),
            TransferStage::Failed(_) | TransferStage::Cancelled => div()
                .w_full()
                .h(bar_height)
                .rounded(px(999.))
                .bg(theme.danger)
                .into_any_element(),
        };

        let (status_color, status_text) = match &transfer.stage {
            TransferStage::Preparing => (theme.muted_foreground, locale.stage_preparing.clone()),
            TransferStage::WaitingDecision => (
                theme.muted_foreground,
                locale.stage_waiting_decision.clone(),
            ),
            TransferStage::Starting | TransferStage::Transferring => {
                let verb = if is_outgoing {
                    &locale.transfer_sending_prefix
                } else {
                    &locale.transfer_receiving_prefix
                };
                let label = if file_count > 1 {
                    let idx = (transfer.files_completed + 1).min(file_count);
                    format!("({idx}/{file_count}) {}", transfer.current_file_name)
                } else {
                    transfer.current_file_name.clone()
                };
                (theme.muted_foreground, format!("{verb} {label}...").into())
            }
            TransferStage::Reconnecting => (theme.warning, locale.stage_reconnecting.clone()),
            TransferStage::Verifying => (
                theme.muted_foreground,
                format!(
                    "{} {}...",
                    locale.transfer_verifying_prefix, transfer.current_file_name
                )
                .into(),
            ),
            TransferStage::Completed => {
                let text = if is_outgoing {
                    locale.transfer_all_sent.clone()
                } else {
                    locale.transfer_all_received.clone()
                };
                (theme.success, text)
            }
            TransferStage::Cancelled => (theme.danger, locale.stage_cancelled.clone()),
            TransferStage::Failed(reason) => (
                theme.danger,
                format!("{}: {reason}", locale.stage_failed_prefix).into(),
            ),
        };

        let show_metrics = matches!(
            transfer.stage,
            TransferStage::Starting
                | TransferStage::Transferring
                | TransferStage::Reconnecting
                | TransferStage::Verifying
                | TransferStage::Completed
        );

        let resume_summary = match (transfer.skipped_files, transfer.resumed_files) {
            (0, 0) => None,
            (s, 0) => Some(format!("{}: {s}", locale.transfer_skipped_label)),
            (0, r) => Some(format!("{}: {r}", locale.transfer_resumed_label)),
            (s, r) => Some(format!(
                "{}: {s} · {}: {r}",
                locale.transfer_skipped_label, locale.transfer_resumed_label
            )),
        };

        let left_status = if let Some(summary) = resume_summary {
            v_flex()
                .flex_1()
                .min_w_0()
                .gap_0p5()
                .child(
                    div()
                        .min_w_0()
                        .overflow_hidden()
                        .text_xs()
                        .text_color(status_color)
                        .child(status_text),
                )
                .child(
                    div()
                        .min_w_0()
                        .overflow_hidden()
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(summary),
                )
                .into_any_element()
        } else {
            div()
                .flex_1()
                .min_w_0()
                .overflow_hidden()
                .text_xs()
                .text_color(status_color)
                .child(status_text)
                .into_any_element()
        };

        let mut footer = h_flex()
            .justify_between()
            .items_center()
            .gap_3()
            .min_w_0()
            .child(left_status);

        if show_metrics {
            footer = footer.child(
                v_flex()
                    .items_end()
                    .flex_shrink_0()
                    .text_xs()
                    .text_color(theme.muted_foreground)
                    .child(format!(
                        "{:.0}% ({}/{})",
                        progress_percent, transfer.chunks_done, transfer.total_chunks
                    ))
                    .child(format!(
                        "{} / {}",
                        format_bytes(transfer.bytes_transferred, locale),
                        format_bytes(transfer.total_bytes, locale)
                    )),
            );
        }

        v_flex()
            .min_w_0()
            .overflow_hidden()
            .gap_3()
            .p_4()
            .rounded(px(PANEL_RADIUS))
            .bg(theme.popover)
            .border_1()
            .border_color(theme.border)
            .child(
                h_flex()
                    .min_w_0()
                    .justify_between()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .overflow_hidden()
                            .text_base()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(theme.foreground)
                            .child(heading_text),
                    )
                    .child(header_actions),
            )
            .child(progress_bar)
            .child(footer)
            .into_any_element()
    }

    /// Отрисовывает отчёт по успешно принятым файлам с размерами и BLAKE3-хэшами.
    pub(super) fn render_transfer_report_modal(
        &self,
        transfer: &TransferStatusView,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let fallback_tree;
        let fallback_hashes;
        let expected_count = transfer.entries.len().max(1);
        let (tree, hashes_by_path) = match self.cached_report_tree.as_ref() {
            Some(cached)
                if cached.transfer_id == transfer.transfer_id
                    && cached.total_bytes == transfer.total_bytes
                    && cached.entry_count == expected_count =>
            {
                (&cached.tree, &cached.hashes)
            }
            _ => {
                fallback_tree = build_tree_from_entries(
                    &transfer.entries,
                    transfer.file_name.as_str(),
                    transfer.total_bytes,
                );
                fallback_hashes = build_report_hashes(&transfer.entries);
                (&fallback_tree, &fallback_hashes)
            }
        };
        let mut rows_col = v_flex().gap_1().min_w_0();
        for (idx, row) in tree.rows.iter().enumerate() {
            let hash_hex = if row.is_dir {
                None
            } else {
                hashes_by_path
                    .get(row.relative_path.as_str())
                    .map(String::as_str)
                    .or(transfer.file_hash_hex.as_deref())
            };
            rows_col = rows_col.child(self.render_report_tree_row(idx, row, hash_hex, cx));
        }

        let theme = cx.theme();
        let locale = self.locale();
        let peer_id_str = transfer.peer_id.to_string();
        let sender_text = self.format_peer_label(&peer_id_str);
        let saved_target = transfer
            .destination_path
            .clone()
            .unwrap_or_else(|| self.selected_download_dir.join(&transfer.file_name));
        let saved_dir_text = if transfer.entries.len() > 1 {
            saved_target.display().to_string()
        } else {
            saved_target
                .parent()
                .unwrap_or(&saved_target)
                .display()
                .to_string()
        };
        let reveal_target = if transfer.entries.len() > 1
            && let Some(first) = transfer.entries.first()
        {
            saved_target.join(resolver::normalize_path(&first.relative_path))
        } else {
            saved_target.clone()
        };
        let metrics_text = format!(
            "{}: {} · {}: {}",
            locale.history_duration_label,
            format_duration(transfer.duration_ms, locale),
            locale.history_speed_label,
            format_transfer_speed(transfer.total_bytes, transfer.duration_ms, locale)
        );
        let summary_text = format!(
            "{}: {} · {}: {} · {}: {}",
            locale.offer_files_count_label,
            tree.total_files,
            locale.offer_folders_count_label,
            tree.total_folders,
            locale.offer_total_size_label,
            format_offer_size(tree.total_bytes, locale)
        );

        let modal = modal_card_container(theme.popover, theme.border)
            .child(modal_header(
                Some((IconName::Check, theme.success)),
                locale.transfer_report_heading.clone(),
                theme.foreground,
                Button::new("close-transfer-report-x")
                    .ghost()
                    .small()
                    .icon(IconName::Close)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.transfer_report_open = false;
                        cx.notify();
                    })),
            ))
            .child(
                v_flex()
                    .gap_1p5()
                    .p_3()
                    .rounded(px(INNER_BOX_RADIUS))
                    .bg(theme.muted)
                    .border_1()
                    .border_color(theme.border)
                    .text_xs()
                    .text_color(theme.secondary_foreground)
                    .child(format!("{}: {}", locale.sender_label, sender_text))
                    .child(format!(
                        "{}: {}",
                        locale.transfer_report_saved_to_label, saved_dir_text
                    ))
                    .child(div().text_color(theme.muted_foreground).child(metrics_text)),
            )
            .child(
                div()
                    .id("transfer-report-scroll")
                    .flex_1()
                    .min_h(px(180.))
                    .overflow_y_scroll()
                    .p_3()
                    .rounded(px(INNER_BOX_RADIUS))
                    .bg(theme.muted)
                    .border_1()
                    .border_color(theme.border)
                    .child(rows_col),
            )
            .child(
                h_flex()
                    .justify_between()
                    .items_center()
                    .gap_3()
                    .pt_2()
                    .child(
                        div()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(summary_text),
                    )
                    .child(
                        div().flex_shrink_0().child(
                            Button::new("open-received-folder")
                                .primary()
                                .small()
                                .rounded(px(999.))
                                .icon(IconName::FolderOpen)
                                .label(locale.transfer_report_open_folder_button.clone())
                                .on_click(cx.listener(move |_, _, _, cx| {
                                    cx.reveal_path(&reveal_target);
                                })),
                        ),
                    ),
            );

        modal_backdrop_container("transfer-report-backdrop")
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.transfer_report_open = false;
                    cx.notify();
                }),
            )
            .child(modal)
            .into_any_element()
    }

    fn render_report_tree_row(
        &self,
        idx: usize,
        row: &OfferTreeRow,
        hash_hex: Option<&str>,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        let name_row = render_tree_name_row(
            row,
            theme.warning,
            theme.muted_foreground,
            theme.border,
            theme.foreground,
        );

        let mut card = v_flex()
            .id(("report-tree-row", idx))
            .gap_2()
            .px_2p5()
            .py_2()
            .rounded(px(INNER_BOX_RADIUS))
            .hover(|style| style.bg(theme.colors.list_hover))
            .child(
                h_flex()
                    .items_center()
                    .justify_between()
                    .gap_3()
                    .min_w_0()
                    .child(name_row)
                    .child(
                        div()
                            .flex_shrink_0()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(format_bytes(row.size, self.locale())),
                    ),
            );

        if let Some(hash) = hash_hex {
            let hash_for_copy = hash.to_string();
            let hash_box = h_flex()
                .items_center()
                .justify_between()
                .gap_2()
                .min_w_0()
                .px_2p5()
                .py_1()
                .rounded(px(6.))
                .bg(theme.popover)
                .border_1()
                .border_color(theme.border)
                .child(
                    div()
                        .flex_shrink_0()
                        .px_1p5()
                        .py_0p5()
                        .rounded(px(4.))
                        .bg(theme.muted)
                        .text_xs()
                        .font_weight(FontWeight::MEDIUM)
                        .text_color(theme.muted_foreground)
                        .child(locale.transfer_report_hash_label.clone()),
                )
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .overflow_hidden()
                        .text_xs()
                        .text_color(theme.secondary_foreground)
                        .child(hash.to_string()),
                )
                .child(
                    Button::new(("copy-report-hash", idx))
                        .ghost()
                        .xsmall()
                        .icon(IconName::Copy)
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.copy_text(hash_for_copy.clone(), cx);
                        })),
                );

            let mut hash_wrapper = h_flex().min_w_0();
            if row.depth > 0 {
                hash_wrapper = hash_wrapper.pl(px(row.depth as f32 * 16.0));
            }
            card = card.child(hash_wrapper.child(div().flex_1().min_w_0().child(hash_box)));
        }

        card.into_any_element()
    }
}
