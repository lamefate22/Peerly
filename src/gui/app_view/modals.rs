//! Модальные окна истории передач, контактов и подтверждения версии ресурсов.

use super::components::*;
use super::*;

impl PeerlyView {
    /// Отрисовывает модальное окно истории завершённых и прерванных передач.
    pub(super) fn render_history_modal(&self, cx: &mut Context<Self>) -> AnyElement {
        let mut list = v_flex().gap_2();
        if self.snapshot.history.is_empty() {
            let (muted, border, muted_fg) = {
                let theme = cx.theme();
                (theme.muted, theme.border, theme.muted_foreground)
            };
            list = list.child(modal_empty_placeholder(
                self.locale().history_empty.clone(),
                muted,
                border,
                muted_fg,
            ));
        } else {
            for entry in &self.snapshot.history {
                list = list.child(self.render_history_row(entry, cx));
            }
        }

        let theme = cx.theme();
        let locale = self.locale();

        let modal = modal_card_container(theme.popover, theme.border)
            .child(modal_header(
                Some((IconName::Clock, theme.foreground)),
                locale.history_heading.clone(),
                theme.foreground,
                Button::new("close-history-x")
                    .ghost()
                    .small()
                    .icon(IconName::Close)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.history_open = false;
                        cx.notify();
                    })),
            ))
            .child(
                div()
                    .id("history-scroll")
                    .flex_1()
                    .min_h(px(180.))
                    .overflow_y_scroll()
                    .child(list),
            )
            .child(
                h_flex().justify_start().items_center().pt_2().child(
                    Button::new("clear-history")
                        .secondary()
                        .small()
                        .icon(IconName::Delete)
                        .disabled(self.snapshot.history.is_empty())
                        .label(locale.history_clear_button.clone())
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.send_command(AppCommand::ClearHistory, cx);
                        })),
                ),
            );

        modal_backdrop_container("history-modal-backdrop")
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.history_open = false;
                    cx.notify();
                }),
            )
            .child(modal)
            .into_any_element()
    }

    fn render_history_row(
        &self,
        entry: &TransferHistoryEntry,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();

        let (dir_icon, dir_label) = match entry.direction {
            TransferDirection::Outgoing => (IconName::ArrowUpRight, &locale.direction_outgoing),
            TransferDirection::Incoming => (IconName::Download, &locale.direction_incoming),
        };
        let (status_color, status_text) = match entry.outcome {
            TransferHistoryOutcome::Completed => {
                (theme.success, locale.history_status_completed.clone())
            }
            TransferHistoryOutcome::Cancelled => (
                theme.muted_foreground,
                locale.history_status_cancelled.clone(),
            ),
            TransferHistoryOutcome::Failed => {
                let text = match &entry.error_reason {
                    Some(reason) => format!("{}: {reason}", locale.history_status_failed).into(),
                    None => locale.history_status_failed.clone(),
                };
                (theme.danger, text)
            }
        };

        let peer_label = self.format_peer_label(&entry.peer_id);
        let metrics_text = format!(
            "{}: {} · {}: {}",
            locale.history_duration_label,
            format_duration(entry.duration_ms, locale),
            locale.history_speed_label,
            format_transfer_speed(entry.transferred_bytes, entry.duration_ms, locale)
        );

        v_flex()
            .gap_1()
            .p_3()
            .rounded(px(8.))
            .bg(theme.muted)
            .border_1()
            .border_color(theme.border)
            .child(
                h_flex()
                    .justify_between()
                    .items_center()
                    .gap_2()
                    .child(
                        h_flex()
                            .flex_1()
                            .min_w_0()
                            .items_center()
                            .gap_2()
                            .child(
                                Icon::new(dir_icon)
                                    .small()
                                    .text_color(theme.muted_foreground),
                            )
                            .child(
                                div()
                                    .flex_1()
                                    .min_w_0()
                                    .text_xs()
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(theme.foreground)
                                    .child(format!("{dir_label}: {}", entry.file_name)),
                            ),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(format_bytes(entry.total_bytes, locale)),
                    ),
            )
            .child(
                h_flex()
                    .justify_between()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(peer_label),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(format_utc_timestamp(entry.timestamp_unix_secs)),
                    ),
            )
            .child(
                h_flex()
                    .flex_wrap()
                    .justify_between()
                    .items_center()
                    .gap_2()
                    .child(div().text_xs().text_color(status_color).child(status_text))
                    .child(
                        div()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(metrics_text),
                    ),
            )
            .into_any_element()
    }

    /// Отрисовывает модальное окно адресной книги контактов.
    pub(super) fn render_contacts_modal(&self, cx: &mut Context<Self>) -> AnyElement {
        let mut list = v_flex().gap_2();
        if self.snapshot.active_config.contacts.is_empty() {
            let (muted, border, muted_fg) = {
                let theme = cx.theme();
                (theme.muted, theme.border, theme.muted_foreground)
            };
            list = list.child(modal_empty_placeholder(
                self.locale().contacts_empty.clone(),
                muted,
                border,
                muted_fg,
            ));
        } else {
            for (idx, contact) in self.snapshot.active_config.contacts.iter().enumerate() {
                list = list.child(self.render_contact_row(idx, contact, cx));
            }
        }

        let theme = cx.theme();
        let locale = self.locale();

        let mut modal = modal_card_container(theme.popover, theme.border)
            .child(modal_header(
                Some((IconName::ContactRound, theme.foreground)),
                locale.contacts_heading.clone(),
                theme.foreground,
                Button::new("close-contacts-x")
                    .ghost()
                    .small()
                    .icon(IconName::Close)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.contacts_open = false;
                        this.contacts_error = None;
                        cx.notify();
                    })),
            ))
            .child(
                div()
                    .id("contacts-scroll")
                    .flex_1()
                    .min_h(px(150.))
                    .overflow_y_scroll()
                    .child(list),
            )
            .child(
                v_flex()
                    .gap_2()
                    .p_3()
                    .rounded(px(INNER_BOX_RADIUS))
                    .bg(theme.muted)
                    .border_1()
                    .border_color(theme.border)
                    .child(Input::new(&self.contact_name_input).cleanable(true))
                    .child(Input::new(&self.contact_target_input).cleanable(true))
                    .child(
                        h_flex()
                            .justify_between()
                            .items_center()
                            .gap_2()
                            .child(
                                Button::new("fill-selected-contact")
                                    .secondary()
                                    .small()
                                    .disabled(self.selected_peer.is_none())
                                    .label(locale.contact_fill_selected_button.clone())
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.fill_contact_from_selected(window, cx);
                                    })),
                            )
                            .child(
                                Button::new("add-contact-btn")
                                    .primary()
                                    .small()
                                    .icon(IconName::UserPlus)
                                    .label(locale.contact_add_button.clone())
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.add_contact(window, cx);
                                    })),
                            ),
                    ),
            );

        if let Some(err) = &self.contacts_error {
            modal = modal.child(inline_error_banner(err.clone(), theme.muted, theme.danger));
        }

        modal_backdrop_container("contacts-modal-backdrop")
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.contacts_open = false;
                    this.contacts_error = None;
                    cx.notify();
                }),
            )
            .child(modal)
            .into_any_element()
    }

    /// Отрисовывает карточку одного сохранённого контакта с проверкой валидности `PeerId`.
    fn render_contact_row(
        &self,
        idx: usize,
        contact: &ContactEntry,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        let parsed_peer = contact.peer_id.parse::<PeerId>().ok();
        let live_peer =
            parsed_peer.and_then(|pid| self.snapshot.peers.iter().find(|p| p.peer_id == pid));

        let (status_color, status_text) = match (parsed_peer, live_peer) {
            (None, _) => (theme.danger, locale.contact_invalid_peer_id_notice.clone()),
            (Some(_), Some(peer)) if peer.is_connected => {
                (theme.success, locale.peer_connected_label.clone())
            }
            (Some(_), Some(_)) => (theme.foreground, locale.peer_discovered_label.clone()),
            (Some(_), None) => (theme.muted_foreground, locale.contact_offline_label.clone()),
        };

        let action_label = if live_peer.is_some() {
            locale.contact_select_button.clone()
        } else {
            locale.contact_connect_button.clone()
        };

        let contact_for_action = contact.clone();
        let peer_for_delete = contact.peer_id.clone();

        h_flex()
            .items_center()
            .justify_between()
            .gap_3()
            .p_3()
            .rounded(px(8.))
            .bg(theme.muted)
            .border_1()
            .border_color(theme.border)
            .child(
                v_flex()
                    .flex_1()
                    .min_w_0()
                    .gap_0p5()
                    .child(
                        h_flex()
                            .items_center()
                            .gap_2()
                            .child(
                                div()
                                    .text_xs()
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(theme.foreground)
                                    .child(contact.name.clone()),
                            )
                            .child(div().text_xs().text_color(status_color).child(status_text)),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(contact.peer_id.clone()),
                    )
                    .child(if let Some(addr) = &contact.address {
                        div()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(addr.clone())
                            .into_any_element()
                    } else {
                        div().into_any_element()
                    }),
            )
            .child(
                h_flex()
                    .gap_1()
                    .child(
                        Button::new(("contact-connect", idx))
                            .secondary()
                            .xsmall()
                            .label(action_label)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.activate_contact(&contact_for_action, cx);
                            })),
                    )
                    .child(
                        Button::new(("contact-delete", idx))
                            .ghost()
                            .xsmall()
                            .icon(IconName::Delete)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.remove_contact(&peer_for_delete, cx);
                            })),
                    ),
            )
            .into_any_element()
    }

    /// Отрисовывает диалог подтверждения импорта темы/локали несовпадающей версии.
    pub(super) fn render_asset_version_modal(
        &self,
        pending: &PendingAssetImport,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();

        let confirm_variant = tinted_button_variant(cx, theme.warning, 0.28, 0.38);

        let info_box = v_flex()
            .gap_1p5()
            .p_3()
            .rounded(px(INNER_BOX_RADIUS))
            .bg(theme.muted)
            .border_1()
            .border_color(theme.border)
            .child(
                div()
                    .text_xs()
                    .font_weight(FontWeight::MEDIUM)
                    .text_color(theme.foreground)
                    .child(pending.file_name().to_string()),
            )
            .child(
                h_flex()
                    .justify_between()
                    .text_xs()
                    .text_color(theme.muted_foreground)
                    .child(locale.asset_version_file_label.clone())
                    .child(
                        div()
                            .text_color(theme.warning)
                            .child(pending.file_version().to_string()),
                    ),
            )
            .child(
                h_flex()
                    .justify_between()
                    .text_xs()
                    .text_color(theme.muted_foreground)
                    .child(locale.asset_version_app_label.clone())
                    .child(
                        div()
                            .text_color(theme.foreground)
                            .child(APP_ASSET_VERSION.to_string()),
                    ),
            );

        let modal = v_flex()
            .w(px(460.))
            .max_w_full()
            .gap_3()
            .p_5()
            .rounded(px(PANEL_RADIUS))
            .bg(theme.popover)
            .border_1()
            .border_color(theme.warning)
            .on_mouse_down(MouseButton::Left, |_, _, cx| {
                cx.stop_propagation();
            })
            .child(modal_header(
                Some((IconName::ShieldAlert, theme.warning)),
                locale.asset_version_mismatch_heading.clone(),
                theme.foreground,
                Button::new("close-asset-version-x")
                    .ghost()
                    .small()
                    .icon(IconName::Close)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.pending_asset_import = None;
                        cx.notify();
                    })),
            ))
            .child(
                div()
                    .text_xs()
                    .text_color(theme.secondary_foreground)
                    .child(locale.asset_version_mismatch_body.clone()),
            )
            .child(info_box)
            .child(
                h_flex()
                    .justify_end()
                    .gap_2()
                    .pt_1()
                    .child(
                        Button::new("cancel-asset-version")
                            .secondary()
                            .small()
                            .rounded(px(999.))
                            .label(locale.cancel_button.clone())
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.pending_asset_import = None;
                                cx.notify();
                            })),
                    )
                    .child(
                        Button::new("confirm-asset-version")
                            .custom(confirm_variant)
                            .small()
                            .rounded(px(999.))
                            .label(locale.asset_apply_anyway_button.clone())
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.confirm_pending_asset_import(cx);
                            })),
                    ),
            );

        modal_backdrop_container("asset-version-modal-backdrop")
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.pending_asset_import = None;
                    cx.notify();
                }),
            )
            .child(modal)
            .into_any_element()
    }
}
