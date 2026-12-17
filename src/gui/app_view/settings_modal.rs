//! Модальное окно настроек приложения.

use super::components::*;
use super::*;

impl PeerlyView {
    /// Кнопки импорта пользовательского ресурса и открытия каталога (для тем и локалей).
    #[allow(clippy::too_many_arguments)]
    fn render_asset_action_buttons(
        &self,
        kind: CustomAssetKind,
        subdir: &'static str,
        import_tip_id: &'static str,
        import_btn_id: &'static str,
        import_tip: String,
        open_tip_id: &'static str,
        open_btn_id: &'static str,
        open_tip: String,
        tooltip_style: TooltipStyle,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let import_style = tooltip_style.clone();
        h_flex()
            .items_center()
            .gap_1()
            .child(
                div()
                    .id(import_tip_id)
                    .tooltip(move |window, cx| {
                        build_styled_tooltip(
                            vec![import_tip.clone()],
                            None,
                            import_style.clone(),
                            window,
                            cx,
                        )
                    })
                    .child(
                        Button::new(import_btn_id)
                            .ghost()
                            .small()
                            .icon(IconName::FilePlus)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.pick_custom_asset(kind, cx);
                            })),
                    ),
            )
            .child(
                div()
                    .id(open_tip_id)
                    .tooltip(move |window, cx| {
                        build_styled_tooltip(
                            vec![open_tip.clone()],
                            None,
                            tooltip_style.clone(),
                            window,
                            cx,
                        )
                    })
                    .child(
                        Button::new(open_btn_id)
                            .ghost()
                            .small()
                            .icon(IconName::Folder)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.open_app_subdir(subdir, cx);
                            })),
                    ),
            )
            .into_any_element()
    }

    /// Отрисовывает выпадающий список выбора максимального размера чанка.
    fn render_chunk_dropdown(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        let selected_label = format_chunk_size_label(self.settings_chunk_size, locale);
        let mut wrapper = div().relative().child(
            div()
                .id("settings-chunk-dropdown-trigger")
                .cursor_pointer()
                .h(px(28.))
                .px_3()
                .rounded(px(999.))
                .bg(theme.secondary)
                .border_1()
                .border_color(theme.border)
                .hover(|style| style.bg(theme.colors.list_hover))
                .on_mouse_down(MouseButton::Left, |_, _, cx| {
                    cx.stop_propagation();
                })
                .on_click(cx.listener(|this, _, _, cx| {
                    this.chunk_dropdown_open = !this.chunk_dropdown_open;
                    cx.notify();
                }))
                .child(
                    h_flex()
                        .h_full()
                        .items_center()
                        .gap_1p5()
                        .text_sm()
                        .text_color(theme.foreground)
                        .child(selected_label)
                        .child(
                            Icon::new(IconName::ChevronDown)
                                .small()
                                .text_color(theme.muted_foreground),
                        ),
                ),
        );

        if self.chunk_dropdown_open {
            let mut menu = v_flex()
                .w(px(124.))
                .p(px(4.))
                .mt(px(4.))
                .rounded(px(INNER_BOX_RADIUS))
                .bg(theme.popover)
                .border_1()
                .border_color(theme.border)
                .on_mouse_down(MouseButton::Left, |_, _, cx| {
                    cx.stop_propagation();
                });

            for &preset in CHUNK_SIZE_PRESETS {
                let is_active = self.settings_chunk_size == preset;
                let option_label = format_chunk_size_label(preset, locale);
                let row_bg = if is_active {
                    theme.colors.list_hover
                } else {
                    theme.popover
                };
                let row_fg = if is_active {
                    theme.foreground
                } else {
                    theme.secondary_foreground
                };
                menu = menu.child(
                    div()
                        .id(("settings-chunk-option", preset))
                        .w_full()
                        .px_2p5()
                        .py_1p5()
                        .rounded(px(6.))
                        .cursor_pointer()
                        .bg(row_bg)
                        .text_sm()
                        .text_color(row_fg)
                        .hover(|style| {
                            style
                                .bg(theme.colors.list_hover)
                                .text_color(theme.foreground)
                        })
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.settings_chunk_size = preset;
                            this.chunk_dropdown_open = false;
                            cx.notify();
                        }))
                        .child(option_label),
                );
            }

            wrapper =
                wrapper.child(deferred(anchored().snap_to_window().child(menu)).with_priority(10));
        }

        wrapper.into_any_element()
    }

    /// Отрисовывает секцию «Главное» окна настроек.
    fn render_settings_general_section(&self, cx: &mut Context<Self>) -> AnyElement {
        let (label_color, muted_fg, muted, secondary, border) = {
            let theme = cx.theme();
            (
                theme.foreground,
                theme.muted_foreground,
                theme.muted,
                theme.secondary,
                theme.border,
            )
        };
        let (
            section_title,
            download_dir_label,
            storage_mode_label,
            history_limit_label,
            download_text,
            system_label,
            current_label,
            storage_hint,
            history_hint,
        ) = {
            let locale = self.locale();
            (
                locale.settings_section_general.clone(),
                locale.settings_download_dir_label.clone(),
                locale.settings_storage_mode_label.clone(),
                locale.settings_history_limit_label.clone(),
                self.settings_download_dir
                    .as_ref()
                    .map(|dir| dir.display().to_string())
                    .unwrap_or_else(|| locale.settings_download_dir_placeholder.to_string()),
                locale.settings_storage_system.clone(),
                locale.settings_storage_current.clone(),
                locale.settings_storage_mode_hint.to_string(),
                locale.settings_history_limit_hint.to_string(),
            )
        };

        let is_system_mode = self.settings_storage_mode == FSMode::System;
        let system_btn = settings_pill_toggle("storage-mode-system", system_label, is_system_mode)
            .on_click(cx.listener(|this, _, _, cx| {
                this.settings_storage_mode = FSMode::System;
                cx.notify();
            }));
        let current_btn =
            settings_pill_toggle("storage-mode-current", current_label, !is_system_mode).on_click(
                cx.listener(|this, _, _, cx| {
                    this.settings_storage_mode = FSMode::Current;
                    cx.notify();
                }),
            );

        let storage_info = self.render_info_tooltip("settings-info-storage", storage_hint, cx);
        let history_info = self.render_info_tooltip("settings-info-history", history_hint, cx);

        settings_section_card(&section_title, muted_fg, muted, border, |box_body| {
            box_body
                .child(
                    h_flex()
                        .items_center()
                        .gap_3()
                        .min_w_0()
                        .child(
                            div()
                                .flex_shrink_0()
                                .text_sm()
                                .text_color(label_color)
                                .child(download_dir_label),
                        )
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .h(px(28.))
                                .px_3()
                                .rounded(px(999.))
                                .bg(secondary)
                                .border_1()
                                .border_color(border)
                                .flex()
                                .items_center()
                                .justify_center()
                                .overflow_hidden()
                                .text_sm()
                                .text_color(if self.settings_download_dir.is_some() {
                                    label_color
                                } else {
                                    muted_fg
                                })
                                .child(download_text),
                        )
                        .child(
                            h_flex()
                                .items_center()
                                .gap_1()
                                .flex_shrink_0()
                                .child(
                                    Button::new("settings-pick-download-dir")
                                        .ghost()
                                        .small()
                                        .icon(IconName::Folder)
                                        .on_click(cx.listener(|this, _, _, cx| {
                                            this.pick_settings_download_folder(cx);
                                        })),
                                )
                                .child(
                                    Button::new("settings-reset-download-dir")
                                        .ghost()
                                        .small()
                                        .icon(IconName::RotateCcw)
                                        .on_click(cx.listener(|this, _, _, cx| {
                                            this.settings_download_dir = None;
                                            cx.notify();
                                        })),
                                ),
                        ),
                )
                .child(
                    h_flex()
                        .items_center()
                        .gap_3()
                        .min_w_0()
                        .child(
                            div()
                                .flex_shrink_0()
                                .text_sm()
                                .text_color(label_color)
                                .child(storage_mode_label),
                        )
                        .child(
                            h_flex()
                                .items_center()
                                .gap_2()
                                .child(system_btn)
                                .child(current_btn)
                                .child(storage_info),
                        ),
                )
                .child(
                    h_flex()
                        .items_center()
                        .gap_3()
                        .min_w_0()
                        .child(
                            div()
                                .flex_shrink_0()
                                .text_sm()
                                .text_color(label_color)
                                .child(history_limit_label),
                        )
                        .child(settings_pill_input(
                            &self.settings_history_limit_input,
                            190.0,
                            secondary,
                            border,
                        ))
                        .child(history_info),
                )
        })
        .into_any_element()
    }

    /// Отрисовывает секцию «Сеть» окна настроек.
    fn render_settings_network_section(&self, cx: &mut Context<Self>) -> AnyElement {
        let (label_color, muted_fg, muted, secondary, border) = {
            let theme = cx.theme();
            (
                theme.foreground,
                theme.muted_foreground,
                theme.muted,
                theme.secondary,
                theme.border,
            )
        };
        let (
            section_title,
            listen_addr_label,
            signaling_url_label,
            ws_encryption_label,
            chunk_size_label,
            allow_insecure_label,
            listen_hint,
            signaling_hint,
            ws_hint,
            chunk_hint,
        ) = {
            let locale = self.locale();
            (
                locale.settings_section_network.clone(),
                locale.settings_listen_addr_label.clone(),
                locale.settings_signaling_url_label.clone(),
                locale.settings_allow_insecure_ws_label.clone(),
                locale.settings_chunk_size_label.clone(),
                if self.settings_allow_insecure_ws {
                    locale.settings_allow_insecure_enabled.clone()
                } else {
                    locale.settings_allow_insecure_disabled.clone()
                },
                locale.settings_listen_addr_hint.to_string(),
                locale.settings_signaling_url_hint.to_string(),
                locale.settings_ws_encryption_hint.to_string(),
                locale.settings_chunk_size_hint.to_string(),
            )
        };

        let allow_insecure_btn = settings_pill_toggle(
            "settings-toggle-insecure-ws",
            allow_insecure_label,
            !self.settings_allow_insecure_ws,
        )
        .on_click(cx.listener(|this, _, _, cx| {
            this.settings_allow_insecure_ws = !this.settings_allow_insecure_ws;
            cx.notify();
        }));

        let listen_info = self.render_info_tooltip("settings-info-listen", listen_hint, cx);
        let signaling_info =
            self.render_info_tooltip("settings-info-signaling", signaling_hint, cx);
        let ws_info = self.render_info_tooltip("settings-info-ws", ws_hint, cx);
        let chunk_info = self.render_info_tooltip("settings-info-chunk", chunk_hint, cx);
        let chunk_dropdown = self.render_chunk_dropdown(cx);

        settings_section_card(&section_title, muted_fg, muted, border, |box_body| {
            box_body
                .child(
                    h_flex()
                        .items_center()
                        .gap_3()
                        .min_w_0()
                        .child(
                            div()
                                .flex_shrink_0()
                                .text_sm()
                                .text_color(label_color)
                                .child(listen_addr_label),
                        )
                        .child(settings_pill_input(
                            &self.settings_listen_input,
                            240.0,
                            secondary,
                            border,
                        ))
                        .child(listen_info),
                )
                .child(
                    h_flex()
                        .items_center()
                        .gap_3()
                        .min_w_0()
                        .child(
                            div()
                                .flex_shrink_0()
                                .text_sm()
                                .text_color(label_color)
                                .child(signaling_url_label),
                        )
                        .child(settings_pill_input(
                            &self.settings_signaling_input,
                            240.0,
                            secondary,
                            border,
                        ))
                        .child(signaling_info),
                )
                .child(
                    h_flex()
                        .items_center()
                        .justify_between()
                        .gap_3()
                        .min_w_0()
                        .child(
                            h_flex()
                                .items_center()
                                .gap_2()
                                .child(
                                    div()
                                        .flex_shrink_0()
                                        .text_sm()
                                        .text_color(label_color)
                                        .child(ws_encryption_label),
                                )
                                .child(allow_insecure_btn)
                                .child(ws_info),
                        )
                        .child(
                            h_flex()
                                .items_center()
                                .gap_2()
                                .child(
                                    div()
                                        .flex_shrink_0()
                                        .text_sm()
                                        .text_color(label_color)
                                        .child(chunk_size_label),
                                )
                                .child(chunk_dropdown)
                                .child(chunk_info),
                        ),
                )
        })
        .into_any_element()
    }

    /// Отрисовывает секцию «Внешний вид» окна настроек.
    fn render_settings_appearance_section(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        let section_title = locale.settings_section_appearance.clone();
        let theme_label = locale.theme_button.clone();
        let locale_label = locale.locale_button.clone();
        let selected_theme_name = self
            .themes
            .get(self.settings_theme_index)
            .map(|t| t.name.clone())
            .unwrap_or_else(|| self.current_theme().name);
        let selected_locale_name = self
            .locales
            .get(self.settings_locale_index)
            .map(|l| l.name.clone())
            .unwrap_or_else(|| locale.name.clone());

        let font_family = theme.font_family.clone();
        let label_color = theme.foreground;
        let secondary_fg = theme.secondary_foreground;
        let muted_fg = theme.muted_foreground;
        let muted = theme.muted;
        let border = theme.border;
        let popover = theme.popover;

        let import_theme_tip = locale.settings_import_theme_tooltip.to_string();
        let open_themes_tip = locale.settings_open_themes_tooltip.to_string();
        let import_locale_tip = locale.settings_import_locale_tooltip.to_string();
        let open_locales_tip = locale.settings_open_locales_tooltip.to_string();

        let theme_btn = Button::new("settings-cycle-theme")
            .secondary()
            .small()
            .rounded(px(999.))
            .label(selected_theme_name)
            .on_click(cx.listener(|this, _, _, cx| {
                if !this.themes.is_empty() {
                    this.settings_theme_index = (this.settings_theme_index + 1) % this.themes.len();
                    cx.notify();
                }
            }));
        let locale_btn = Button::new("settings-cycle-locale")
            .secondary()
            .small()
            .rounded(px(999.))
            .label(selected_locale_name)
            .on_click(cx.listener(|this, _, _, cx| {
                if !this.locales.is_empty() {
                    this.settings_locale_index =
                        (this.settings_locale_index + 1) % this.locales.len();
                    cx.notify();
                }
            }));

        let tooltip_style = TooltipStyle {
            popover,
            border,
            fg: label_color,
            secondary_fg,
            font_family,
        };
        let theme_actions = self.render_asset_action_buttons(
            CustomAssetKind::Theme,
            "themes",
            "settings-import-theme-tip",
            "settings-import-theme",
            import_theme_tip,
            "settings-open-themes-dir-tip",
            "settings-open-themes-dir",
            open_themes_tip,
            tooltip_style.clone(),
            cx,
        );
        let locale_actions = self.render_asset_action_buttons(
            CustomAssetKind::Locale,
            "locales",
            "settings-import-locale-tip",
            "settings-import-locale",
            import_locale_tip,
            "settings-open-locales-dir-tip",
            "settings-open-locales-dir",
            open_locales_tip,
            tooltip_style,
            cx,
        );

        settings_section_card(&section_title, muted_fg, muted, border, |box_body| {
            box_body
                .child(
                    h_flex()
                        .items_center()
                        .gap_3()
                        .child(
                            div()
                                .min_w(px(56.))
                                .text_sm()
                                .text_color(label_color)
                                .child(theme_label),
                        )
                        .child(theme_btn)
                        .child(theme_actions),
                )
                .child(
                    h_flex()
                        .items_center()
                        .gap_3()
                        .child(
                            div()
                                .min_w(px(56.))
                                .text_sm()
                                .text_color(label_color)
                                .child(locale_label),
                        )
                        .child(locale_btn)
                        .child(locale_actions),
                )
        })
        .into_any_element()
    }

    /// Отрисовывает нижнюю панель действий окна настроек.
    fn render_settings_actions(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let save_label = self.locale().settings_save_button.clone();
        let save_variant = tinted_button_variant(cx, theme.success, 0.30, 0.40);

        h_flex()
            .justify_end()
            .pt_1()
            .child(
                Button::new("settings-save")
                    .custom(save_variant)
                    .small()
                    .rounded(px(999.))
                    .disabled(self.pending_settings_seq.is_some())
                    .label(save_label)
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.save_settings(window, cx);
                    })),
            )
            .into_any_element()
    }

    /// Отрисовывает модальное окно настроек из декомпозированных секций.
    pub(super) fn render_settings_modal(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let heading = self.locale().settings_heading.clone();
        let label_color = theme.foreground;
        let muted = theme.muted;
        let border = theme.border;
        let popover = theme.popover;
        let danger = theme.danger;

        let sections = v_flex()
            .gap_3()
            .child(self.render_settings_general_section(cx))
            .child(self.render_settings_network_section(cx))
            .child(self.render_settings_appearance_section(cx));

        let mut modal = v_flex()
            .w(px(SETTINGS_MODAL_WIDTH))
            .max_w_full()
            .max_h(px(MODAL_MAX_HEIGHT))
            .gap_3()
            .p_5()
            .rounded(px(PANEL_RADIUS))
            .bg(popover)
            .border_1()
            .border_color(border)
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    cx.stop_propagation();
                    if this.chunk_dropdown_open {
                        this.chunk_dropdown_open = false;
                        cx.notify();
                    }
                }),
            )
            .child(modal_header(
                None,
                heading,
                label_color,
                Button::new("close-settings-x")
                    .ghost()
                    .small()
                    .icon(IconName::Close)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.settings_open = false;
                        this.chunk_dropdown_open = false;
                        this.settings_error = None;
                        cx.notify();
                    })),
            ))
            .child(
                div()
                    .id("settings-scroll")
                    .flex_1()
                    .min_h(px(180.))
                    .overflow_y_scroll()
                    .child(sections),
            );

        if let Some(err) = &self.settings_error {
            modal = modal.child(inline_error_banner(err.clone(), muted, danger));
        }

        modal = modal.child(self.render_settings_actions(cx));

        modal_backdrop_container("settings-modal-backdrop")
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.settings_open = false;
                    this.chunk_dropdown_open = false;
                    this.settings_error = None;
                    cx.notify();
                }),
            )
            .child(modal)
            .into_any_element()
    }
}
