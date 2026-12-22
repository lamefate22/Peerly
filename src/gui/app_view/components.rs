//! Общие UI-компоненты и панели основного окна PeerlyView.

use super::*;
use crate::app::handle::NatStatus;
use gpui_kit::SharedString;

/// Возвращает единый контейнер карточки модального окна с общими размерами и отступами.
pub(super) fn modal_card_container(
    popover: gpui_kit::Hsla,
    border: gpui_kit::Hsla,
) -> gpui_kit::Div {
    v_flex()
        .w(px(MODAL_WIDTH))
        .max_w_full()
        .max_h(px(MODAL_MAX_HEIGHT))
        .gap_3()
        .p_5()
        .rounded(px(PANEL_RADIUS))
        .bg(popover)
        .border_1()
        .border_color(border)
        .on_mouse_down(MouseButton::Left, |_, _, cx| {
            cx.stop_propagation();
        })
}

/// Возвращает единый затемнённый фон модального окна под верхней панелью приложения.
pub(super) fn modal_backdrop_container(id: &'static str) -> gpui_kit::Stateful<gpui_kit::Div> {
    div()
        .id(id)
        .absolute()
        .top(px(TITLEBAR_HEIGHT))
        .left_0()
        .right_0()
        .bottom_0()
        .flex()
        .items_center()
        .justify_center()
        .p_4()
        .bg(rgba(0x00000099))
}

/// Единая шапка модального окна с опциональной иконкой, заголовком и кнопкой закрытия.
pub(super) fn modal_header(
    icon: Option<(IconName, gpui_kit::Hsla)>,
    title: impl Into<gpui_kit::SharedString>,
    title_color: gpui_kit::Hsla,
    close_button: Button,
) -> gpui_kit::Div {
    let mut left = h_flex().items_center().gap_2();
    if let Some((icon_name, icon_color)) = icon {
        left = left.child(
            Icon::new(icon_name)
                .with_size(px(MODAL_HEADER_ICON_SIZE))
                .text_color(icon_color),
        );
    }
    left = left.child(
        div()
            .text_base()
            .font_weight(FontWeight::SEMIBOLD)
            .text_color(title_color)
            .child(title.into()),
    );

    h_flex()
        .h(px(MODAL_HEADER_HEIGHT))
        .justify_between()
        .items_center()
        .gap_3()
        .child(left)
        .child(close_button)
}

/// Единая заглушка для пустых списков внутри модальных окон (история, контакты).
pub(super) fn modal_empty_placeholder(
    text: impl Into<gpui_kit::SharedString>,
    muted: gpui_kit::Hsla,
    border: gpui_kit::Hsla,
    muted_fg: gpui_kit::Hsla,
) -> gpui_kit::Div {
    div()
        .p_3()
        .rounded(px(INNER_BOX_RADIUS))
        .bg(muted)
        .border_1()
        .border_color(border)
        .text_xs()
        .text_color(muted_fg)
        .child(text.into())
}

/// Единый баннер ошибки валидации внутри модальных окон (контакты, настройки).
pub(super) fn inline_error_banner(
    err: impl Into<gpui_kit::SharedString>,
    muted: gpui_kit::Hsla,
    danger: gpui_kit::Hsla,
) -> gpui_kit::Div {
    div()
        .p_2()
        .rounded(px(6.))
        .bg(muted)
        .border_1()
        .border_color(danger)
        .text_xs()
        .text_color(danger)
        .child(err.into())
}

/// Параметры оформления всплывающей подсказки со шрифтом приложения.
#[derive(Clone)]
pub(super) struct TooltipStyle {
    pub popover: gpui_kit::Hsla,
    pub border: gpui_kit::Hsla,
    pub fg: gpui_kit::Hsla,
    pub secondary_fg: gpui_kit::Hsla,
    pub font_family: gpui_kit::SharedString,
}

/// Собирает стилизованный текстовый или многострочный тултип со шрифтом приложения.
pub(super) fn build_styled_tooltip(
    lines: Vec<String>,
    width: Option<f32>,
    style: TooltipStyle,
    window: &mut Window,
    cx: &mut gpui_kit::App,
) -> gpui_kit::AnyView {
    let highlight_heading = width.is_some() && lines.len() > 1;
    let TooltipStyle {
        popover,
        border,
        fg,
        secondary_fg,
        font_family,
    } = style;
    Tooltip::element(move |_, _| {
        let mut col = v_flex()
            .max_w_full()
            .gap_1()
            .font_family(font_family.clone());
        if let Some(w) = width {
            col = col.w(px(w)).py_1();
        }
        for (idx, line) in lines.iter().enumerate() {
            let is_bullet = line.starts_with("• ");
            let mut line_div =
                div()
                    .text_xs()
                    .text_color(if !highlight_heading || is_bullet || idx == 0 {
                        fg
                    } else {
                        secondary_fg
                    });
            if highlight_heading && idx == 0 {
                line_div = line_div.font_weight(FontWeight::MEDIUM);
            }
            col = col.child(line_div.child(line.clone()));
        }
        col
    })
    .bg(popover)
    .border_color(border)
    .build(window, cx)
}

/// Создаёт тонированный вариант кнопки для акцентных действий интерфейса.
pub(super) fn tinted_button_variant(
    cx: &gpui_kit::App,
    accent: gpui_kit::Hsla,
    hover_alpha: f32,
    active_alpha: f32,
) -> ButtonCustomVariant {
    ButtonCustomVariant::new(cx)
        .color(accent)
        .foreground(accent)
        .hover(accent.opacity(hover_alpha))
        .active(accent.opacity(active_alpha))
}

/// Формирует левую часть строки дерева файлов/папок с отступами вложенности и иконкой.
pub(super) fn render_tree_name_row(
    row: &OfferTreeRow,
    warning_color: gpui_kit::Hsla,
    muted_fg: gpui_kit::Hsla,
    border_color: gpui_kit::Hsla,
    fg_color: gpui_kit::Hsla,
) -> gpui_kit::Div {
    let (icon_name, icon_color, display_name, weight) = if row.is_dir {
        (
            IconName::Folder,
            warning_color,
            format!("{}/", row.name),
            FontWeight::MEDIUM,
        )
    } else {
        (
            IconName::File,
            muted_fg,
            row.name.clone(),
            FontWeight::NORMAL,
        )
    };

    let mut name_row = h_flex().flex_1().min_w_0().items_center().gap_2();
    if row.depth > 0 {
        let mut indent = h_flex().items_center().flex_shrink_0();
        for _ in 0..row.depth {
            indent = indent.child(
                div()
                    .w(px(16.))
                    .h(px(18.))
                    .border_l_1()
                    .border_color(border_color),
            );
        }
        name_row = name_row.child(indent);
    }
    name_row
        .child(Icon::new(icon_name).small().text_color(icon_color))
        .child(
            div()
                .flex_1()
                .min_w_0()
                .overflow_hidden()
                .text_xs()
                .font_weight(weight)
                .text_color(fg_color)
                .child(display_name),
        )
}

pub(super) fn settings_pill_toggle(
    id: &'static str,
    label: impl Into<gpui_kit::SharedString>,
    active: bool,
) -> Button {
    let btn = Button::new(id)
        .small()
        .rounded(px(999.))
        .label(label.into());
    if active {
        btn.primary()
    } else {
        btn.secondary()
    }
}

pub(super) fn settings_pill_input(
    input: &Entity<InputState>,
    width: f32,
    bg: gpui_kit::Hsla,
    border: gpui_kit::Hsla,
) -> gpui_kit::Div {
    div()
        .w(px(width))
        .h(px(28.))
        .px_3()
        .rounded(px(999.))
        .bg(bg)
        .border_1()
        .border_color(border)
        .flex()
        .items_center()
        .child(Input::new(input).small().appearance(false))
}

pub(super) fn settings_section_card(
    title: &str,
    title_color: gpui_kit::Hsla,
    bg: gpui_kit::Hsla,
    border: gpui_kit::Hsla,
    build_body: impl FnOnce(gpui_kit::Div) -> gpui_kit::Div,
) -> gpui_kit::Div {
    let box_body = build_body(
        v_flex()
            .gap_3()
            .p_3p5()
            .rounded(px(INNER_BOX_RADIUS))
            .bg(bg)
            .border_1()
            .border_color(border),
    );

    v_flex()
        .gap_1p5()
        .child(
            div()
                .text_xs()
                .text_color(title_color)
                .child(title.to_string()),
        )
        .child(box_body)
}

impl PeerlyView {
    pub(super) fn render_title_bar(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let is_windows = cfg!(target_os = "windows");

        let mut min_btn = div()
            .id("window-minimize")
            .w(px(34.))
            .h(px(TITLEBAR_HEIGHT))
            .flex()
            .items_center()
            .justify_center()
            .cursor_pointer()
            .text_color(theme.foreground)
            .hover(|style| style.bg(theme.secondary).text_color(theme.foreground))
            .child(Icon::new(IconName::Minus).small());
        if is_windows {
            min_btn = min_btn.window_control_area(WindowControlArea::Min);
        } else {
            min_btn = min_btn.on_click(|_, window, _| {
                window.minimize_window();
            });
        }

        let mut close_btn = div()
            .id("window-close")
            .w(px(34.))
            .h(px(TITLEBAR_HEIGHT))
            .flex()
            .items_center()
            .justify_center()
            .cursor_pointer()
            .text_color(theme.foreground)
            .hover(|style| style.bg(theme.danger).text_color(theme.danger_foreground))
            .child(Icon::new(IconName::Close).small());
        if is_windows {
            close_btn = close_btn.window_control_area(WindowControlArea::Close);
        } else {
            close_btn = close_btn.on_click(|_, window, _| {
                window.remove_window();
            });
        }

        let mut drag_region = div()
            .id("titlebar-drag-region")
            .flex_1()
            .h_full()
            .on_double_click(|_, window, _| {
                window.zoom_window();
            });
        if is_windows {
            drag_region = drag_region.window_control_area(WindowControlArea::Drag);
        } else {
            drag_region = drag_region.on_mouse_down(MouseButton::Left, |_, window, _| {
                window.start_window_move();
            });
        }

        h_flex()
            .h(px(TITLEBAR_HEIGHT))
            .flex_shrink_0()
            .items_center()
            .bg(theme.background)
            .border_b_1()
            .border_color(theme.border)
            .child(
                div()
                    .id("topbar-menu-btn")
                    .w(px(38.))
                    .h(px(TITLEBAR_HEIGHT))
                    .flex()
                    .items_center()
                    .justify_center()
                    .cursor_pointer()
                    .bg(if self.menu_open {
                        theme.secondary
                    } else {
                        theme.transparent
                    })
                    .border_b_2()
                    .border_color(if self.menu_open {
                        theme.foreground
                    } else {
                        theme.transparent
                    })
                    .text_color(theme.foreground)
                    .hover(|style| style.bg(theme.secondary).text_color(theme.foreground))
                    .child(Icon::new(IconName::Menu).small())
                    .on_mouse_down(MouseButton::Left, |_, _, cx| {
                        cx.stop_propagation();
                    })
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.menu_open = !this.menu_open;
                        cx.notify();
                    })),
            )
            .child(drag_region)
            .child(
                h_flex()
                    .items_center()
                    .h_full()
                    .child(min_btn)
                    .child(close_btn),
            )
            .into_any_element()
    }

    pub(super) fn render_menu_dropdown(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        let theme_label = format!("{}: {}", locale.theme_button, self.current_theme().name);
        let locale_label = format!("{}: {}", locale.locale_button, locale.name);

        let menu_item = |id: &'static str, label: gpui_kit::SharedString| {
            div()
                .id(id)
                .w_full()
                .px(px(6.))
                .py(px(6.))
                .cursor_pointer()
                .text_xs()
                .text_color(theme.secondary_foreground)
                .hover(|style| {
                    style
                        .bg(theme.colors.list_hover)
                        .text_color(theme.foreground)
                })
                .child(label)
        };

        let menu_card = v_flex()
            .p(px(6.))
            .bg(theme.popover)
            .border_1()
            .border_color(theme.border)
            .on_mouse_down(MouseButton::Left, |_, _, cx| {
                cx.stop_propagation();
            })
            .child(
                menu_item("menu-open-settings", locale.settings_button.clone()).on_click(
                    cx.listener(|this, _, window, cx| {
                        this.open_settings(window, cx);
                    }),
                ),
            )
            .child(
                menu_item("menu-cycle-theme", theme_label.into()).on_click(cx.listener(
                    |this, _, _, cx| {
                        this.cycle_theme(cx);
                    },
                )),
            )
            .child(
                menu_item("menu-cycle-locale", locale_label.into()).on_click(cx.listener(
                    |this, _, window, cx| {
                        this.cycle_locale(window, cx);
                    },
                )),
            );

        div()
            .id("topbar-menu-backdrop")
            .absolute()
            .top(px(TITLEBAR_HEIGHT))
            .left_0()
            .right_0()
            .bottom_0()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.menu_open = false;
                    cx.notify();
                }),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .items_start()
                    .pt(px(2.))
                    .pl(px(4.))
                    .child(menu_card),
            )
            .into_any_element()
    }

    /// Возвращает текст, цвет и иконку статуса signaling-подключения.
    fn signaling_status_presentation(
        &self,
        theme: &gpui_kit::component::Theme,
        locale: &UiLocale,
    ) -> (SharedString, gpui_kit::Hsla, IconName) {
        match &self.snapshot.signaling {
            SignalingStatus::Registered { encrypted, .. } => {
                let host = extract_signaling_host(
                    self.snapshot.active_config.network.signaling_url.as_deref(),
                    &locale.signaling_host_fallback,
                );
                let (color, icon) = if *encrypted {
                    (theme.success, IconName::ShieldCheck)
                } else {
                    (theme.danger, IconName::ShieldAlert)
                };
                (
                    format!("{} {host}", locale.signaling_connected_prefix).into(),
                    color,
                    icon,
                )
            }
            SignalingStatus::Connecting => (
                locale.signaling_connecting.clone(),
                theme.warning,
                IconName::ShieldAlert,
            ),
            SignalingStatus::Unavailable(_) => (
                locale.signaling_unavailable.clone(),
                theme.warning,
                IconName::ShieldAlert,
            ),
            SignalingStatus::Disabled => (
                locale.signaling_disabled.clone(),
                theme.muted_foreground,
                IconName::ShieldOff,
            ),
        }
    }

    /// Отрисовывает одну строку собственного сетевого адреса с бейджем и кнопкой копирования.
    fn build_own_addr_row(
        &self,
        idx: usize,
        addr: &Multiaddr,
        badge: SharedString,
        colors: (gpui_kit::Hsla, gpui_kit::Hsla, gpui_kit::Hsla),
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let (badge_color, badge_bg, text_color) = colors;
        let addr_str: SharedString = addr.to_string().into();
        let addr_for_copy = addr_str.clone();
        h_flex()
            .items_center()
            .justify_between()
            .gap_2()
            .min_w_0()
            .child(
                div()
                    .flex_shrink_0()
                    .px_1p5()
                    .py_0p5()
                    .rounded(px(4.))
                    .bg(badge_bg)
                    .text_xs()
                    .text_color(badge_color)
                    .child(badge),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .overflow_hidden()
                    .text_xs()
                    .text_color(text_color)
                    .child(addr_str),
            )
            .child(
                Button::new(("copy-own-addr", idx))
                    .ghost()
                    .xsmall()
                    .icon(IconName::Copy)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.copy_text(addr_for_copy.to_string(), cx);
                    })),
            )
            .into_any_element()
    }

    /// Отрисовывает блок предупреждений о TUN VPN и/или переназначении портов NAT.
    fn render_network_warnings(
        &self,
        warning_color: gpui_kit::Hsla,
        locale: &UiLocale,
    ) -> Vec<AnyElement> {
        let build_row = |text: SharedString| {
            h_flex()
                .items_center()
                .gap_2()
                .text_xs()
                .text_color(warning_color)
                .child(
                    Icon::new(IconName::ShieldAlert)
                        .xsmall()
                        .text_color(warning_color),
                )
                .child(text)
                .into_any_element()
        };
        let mut warnings = Vec::with_capacity(2);
        if self.snapshot.tun_detected {
            warnings.push(build_row(locale.tun_vpn_warning.clone()));
        }
        if self.snapshot.nat_status == NatStatus::PortRewriting {
            warnings.push(build_row(locale.nat_port_rewriting_warning.clone()));
        }
        warnings
    }

    /// Отрисовывает пилюлю собственного кода signaling или заглушку.
    fn render_signaling_code_pill(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        match &self.snapshot.signaling {
            SignalingStatus::Registered { code, .. } => {
                let code_for_copy = code.clone();
                Button::new("copy-own-signaling-code")
                    .secondary()
                    .small()
                    .label(code.clone())
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.copy_text(code_for_copy.clone(), cx);
                    }))
                    .into_any_element()
            }
            _ => div()
                .px_3()
                .py_1p5()
                .rounded(px(6.))
                .bg(theme.muted)
                .border_1()
                .border_color(theme.border)
                .text_xs()
                .text_color(theme.muted_foreground)
                .child(locale.signaling_code_placeholder.clone())
                .into_any_element(),
        }
    }

    pub(super) fn render_network_card(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        let (sig_text, sig_color, sig_icon) = self.signaling_status_presentation(theme, locale);
        let popover = theme.popover;
        let border = theme.border;
        let muted = theme.muted;
        let muted_fg = theme.muted_foreground;
        let fg = theme.foreground;
        let accent_info = theme.colors.blue;
        let warning_color = theme.warning;
        let public_badge_color = if self.snapshot.nat_status == NatStatus::DirectExternal {
            theme.success
        } else {
            accent_info
        };
        let label_heading = locale.listen_addresses_label.clone();
        let label_empty = locale.no_listen_addresses.clone();
        let public_badge = locale.address_public_badge.clone();
        let local_badge = locale.address_local_badge.clone();
        let connect_label = locale.connect_button.clone();
        let warnings = self.render_network_warnings(warning_color, locale);
        let code_pill = self.render_signaling_code_pill(cx);

        let mut listen_rows = v_flex().gap_1().min_w_0();
        let has_any_addr = !self.snapshot.external_addresses.is_empty()
            || !self.snapshot.listen_addresses.is_empty();
        if !has_any_addr {
            listen_rows =
                listen_rows.child(div().text_xs().text_color(muted_fg).child(label_empty));
        } else {
            let mut row_idx = 0usize;
            for addr in &self.snapshot.external_addresses {
                listen_rows = listen_rows.child(self.build_own_addr_row(
                    row_idx,
                    addr,
                    public_badge.clone(),
                    (public_badge_color, public_badge_color.opacity(0.16), fg),
                    cx,
                ));
                row_idx += 1;
            }
            for addr in &self.snapshot.listen_addresses {
                listen_rows = listen_rows.child(self.build_own_addr_row(
                    row_idx,
                    addr,
                    local_badge.clone(),
                    (muted_fg, popover, muted_fg),
                    cx,
                ));
                row_idx += 1;
            }
        }

        let mut card = v_flex()
            .gap_3()
            .p_4()
            .rounded(px(12.))
            .bg(popover)
            .border_1()
            .border_color(border)
            .child(
                h_flex()
                    .justify_between()
                    .items_center()
                    .gap_3()
                    .child(
                        h_flex()
                            .items_center()
                            .gap_2()
                            .child(Icon::new(IconName::Globe).small().text_color(accent_info))
                            .child(
                                div()
                                    .text_sm()
                                    .font_weight(FontWeight::MEDIUM)
                                    .text_color(muted_fg)
                                    .child(label_heading),
                            ),
                    )
                    .child(
                        h_flex()
                            .items_center()
                            .gap_2()
                            .min_w_0()
                            .child(div().text_xs().text_color(muted_fg).child(sig_text))
                            .child(Icon::new(sig_icon).small().text_color(sig_color)),
                    ),
            )
            .child(
                div()
                    .id("listen-addresses-scroll")
                    .max_h(px(84.))
                    .overflow_y_scroll()
                    .px_3()
                    .py_2()
                    .rounded(px(8.))
                    .bg(muted)
                    .border_1()
                    .border_color(border)
                    .child(listen_rows),
            );

        for warning in warnings {
            card = card.child(warning);
        }

        card.child(
            h_flex()
                .gap_2()
                .items_center()
                .child(code_pill)
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .on_mouse_down(MouseButton::Left, |_, _, cx| {
                            cx.stop_propagation();
                        })
                        .child(Input::new(&self.connect_input).cleanable(true)),
                )
                .child(
                    Button::new("connect-peer")
                        .primary()
                        .rounded(px(999.))
                        .icon(IconName::ArrowUpRight)
                        .label(connect_label)
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.connect_by_input(window, cx);
                        })),
                ),
        )
        .into_any_element()
    }

    pub(super) fn render_peers_panel(&self, cx: &mut Context<Self>) -> AnyElement {
        let (popover, border, muted, muted_foreground, cyan) = {
            let theme = cx.theme();
            (
                theme.popover,
                theme.border,
                theme.muted,
                theme.muted_foreground,
                theme.colors.cyan,
            )
        };
        let peers_empty = self.locale().peers_empty.clone();
        let peers_heading = self.locale().peers_heading.clone();

        let mut list = v_flex().gap_1();
        if self.snapshot.peers.is_empty() {
            list = list.child(
                div()
                    .p_4()
                    .text_xs()
                    .text_color(muted_foreground)
                    .child(peers_empty),
            );
        } else {
            for (idx, peer) in self.snapshot.peers.iter().enumerate() {
                list = list.child(self.render_peer_row(idx, peer, cx));
            }
        }

        v_flex()
            .flex_1()
            .min_w_0()
            .min_h_0()
            .gap_3()
            .p_4()
            .rounded(px(12.))
            .bg(popover)
            .border_1()
            .border_color(border)
            .child(
                h_flex()
                    .justify_between()
                    .items_center()
                    .child(
                        h_flex()
                            .items_center()
                            .gap_2()
                            .child(Icon::new(IconName::Share2).small().text_color(cyan))
                            .child(
                                div()
                                    .text_sm()
                                    .font_weight(FontWeight::MEDIUM)
                                    .text_color(muted_foreground)
                                    .child(peers_heading),
                            ),
                    )
                    .child(
                        div()
                            .px_2()
                            .py_0p5()
                            .rounded(px(999.))
                            .bg(muted)
                            .border_1()
                            .border_color(border)
                            .text_xs()
                            .text_color(muted_foreground)
                            .child(self.snapshot.peers.len().to_string()),
                    ),
            )
            .child(
                div()
                    .id("peers-scroll")
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scroll()
                    .p_2()
                    .rounded(px(8.))
                    .bg(muted)
                    .border_1()
                    .border_color(border)
                    .child(list),
            )
            .into_any_element()
    }

    fn render_peer_row(&self, idx: usize, peer: &PeerInfo, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();
        let peer_id = peer.peer_id;
        let peer_id_str = peer_id.to_string();
        let is_selected = self.selected_peer == Some(peer_id);
        let endpoint_text = format_peer_endpoint(peer, locale);
        let full_address = format_full_peer_address(peer).unwrap_or_else(|| peer_id_str.clone());
        let contact_name = self.contact_name_for_peer(&peer_id_str);
        let (status_color, status_text) = if peer.is_connected {
            (theme.success, locale.peer_connected_label.clone())
        } else {
            (theme.muted_foreground, locale.peer_discovered_label.clone())
        };

        let mut row = div()
            .id(("peer-row", idx))
            .cursor_pointer()
            .px_3()
            .py_2()
            .rounded(px(6.))
            .border_1()
            .bg(if is_selected {
                theme.colors.list_active
            } else {
                theme.transparent
            })
            .border_color(if is_selected {
                theme.border
            } else {
                theme.transparent
            })
            .hover(|style| style.bg(theme.colors.list_hover))
            .on_click(cx.listener(move |this, _, _, cx| {
                this.selected_peer = if this.selected_peer == Some(peer_id) {
                    None
                } else {
                    Some(peer_id)
                };
                cx.notify();
            }))
            .on_mouse_down(
                MouseButton::Right,
                cx.listener(move |this, _, _, cx| {
                    cx.stop_propagation();
                    this.copy_text(full_address.clone(), cx);
                }),
            );

        let title_line = match contact_name {
            Some(alias) => format!("{alias} · {peer_id_str}"),
            None => peer_id_str,
        };

        row = row.child(
            h_flex()
                .items_center()
                .justify_between()
                .gap_3()
                .min_w_0()
                .child(
                    v_flex()
                        .flex_1()
                        .min_w_0()
                        .gap_0p5()
                        .child(
                            div()
                                .min_w_0()
                                .text_xs()
                                .font_weight(FontWeight::MEDIUM)
                                .text_color(if is_selected {
                                    theme.foreground
                                } else {
                                    theme.secondary_foreground
                                })
                                .child(title_line),
                        )
                        .child(
                            h_flex()
                                .items_center()
                                .gap_2()
                                .min_w_0()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(theme.muted_foreground)
                                        .child(endpoint_text),
                                )
                                .child(
                                    h_flex()
                                        .items_center()
                                        .gap_1()
                                        .child(
                                            div()
                                                .w(px(6.))
                                                .h(px(6.))
                                                .rounded(px(999.))
                                                .bg(status_color),
                                        )
                                        .child(
                                            div()
                                                .text_xs()
                                                .text_color(status_color)
                                                .child(status_text),
                                        ),
                                ),
                        ),
                )
                .child(if is_selected {
                    Icon::new(IconName::Check)
                        .small()
                        .text_color(theme.success)
                        .into_any_element()
                } else {
                    div().w(px(16.)).into_any_element()
                }),
        );

        row.into_any_element()
    }

    pub(super) fn render_send_card(&self, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let locale = self.locale();

        let has_active_non_terminal = self
            .snapshot
            .active_transfer
            .as_ref()
            .is_some_and(|t| !t.stage.is_terminal());

        let has_sources = !self.selected_sources.is_empty();
        let can_send = self.selected_peer.is_some() && has_sources && !has_active_non_terminal;

        let queue_box = if !has_sources {
            v_flex()
                .w_full()
                .min_w_0()
                .px_3()
                .py_2()
                .gap_0p5()
                .rounded(px(INNER_BOX_RADIUS))
                .bg(theme.muted)
                .border_1()
                .border_color(theme.border)
                .items_center()
                .child(
                    div()
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(locale.no_file_selected.clone()),
                )
                .child(
                    div()
                        .text_xs()
                        .text_color(theme.muted_foreground.opacity(0.75))
                        .child(locale.drop_hint.clone()),
                )
                .into_any_element()
        } else {
            let mut rows = v_flex().gap_1().min_w_0();
            for (idx, item) in self.selected_sources.iter().enumerate() {
                let (icon_name, icon_color) = if item.is_dir {
                    (IconName::Folder, theme.warning)
                } else {
                    (IconName::File, theme.muted_foreground)
                };
                rows = rows.child(
                    h_flex()
                        .id(("selected-source-row", idx))
                        .items_center()
                        .justify_between()
                        .gap_2()
                        .min_w_0()
                        .px_2()
                        .py_1()
                        .rounded(px(6.))
                        .bg(theme.popover)
                        .border_1()
                        .border_color(theme.border)
                        .child(
                            h_flex()
                                .flex_1()
                                .min_w_0()
                                .items_center()
                                .gap_1p5()
                                .child(Icon::new(icon_name).small().text_color(icon_color))
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .overflow_hidden()
                                        .text_xs()
                                        .text_color(theme.foreground)
                                        .child(item.label.clone()),
                                ),
                        )
                        .child(
                            Button::new(("remove-selected-source", idx))
                                .ghost()
                                .xsmall()
                                .icon(IconName::Close)
                                .on_click(cx.listener(move |this, _, _, cx| {
                                    this.remove_source_at(idx, cx);
                                })),
                        ),
                );
            }

            div()
                .id("selected-sources-scroll")
                .w_full()
                .min_w_0()
                .max_h(px(124.))
                .overflow_y_scroll()
                .p_1p5()
                .rounded(px(INNER_BOX_RADIUS))
                .bg(theme.muted)
                .border_1()
                .border_color(theme.border)
                .child(rows)
                .into_any_element()
        };

        let mut choose_wrap = div().relative().child(
            Button::new("choose-source-menu-btn")
                .secondary()
                .selected(self.source_menu_open)
                .rounded(px(999.))
                .icon(IconName::FolderOpen)
                .label(locale.choose_file_button.clone())
                .on_click(cx.listener(|this, _, _, cx| {
                    this.menu_open = false;
                    this.source_menu_open = !this.source_menu_open;
                    cx.notify();
                })),
        );

        if self.source_menu_open {
            let popup = v_flex()
                .min_w(px(160.))
                .p_1p5()
                .gap_1()
                .rounded(px(INNER_BOX_RADIUS))
                .bg(theme.popover)
                .border_1()
                .border_color(theme.border)
                .shadow_md()
                .on_mouse_down(MouseButton::Left, |_, _, cx| {
                    cx.stop_propagation();
                })
                .child(
                    Button::new("pick-source-files")
                        .ghost()
                        .small()
                        .w_full()
                        .justify_start()
                        .icon(IconName::Files)
                        .label(locale.choose_files_option.clone())
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.pick_source_files(cx);
                        })),
                )
                .child(
                    Button::new("pick-source-folder")
                        .ghost()
                        .small()
                        .w_full()
                        .justify_start()
                        .icon(IconName::FolderOpen)
                        .label(locale.choose_folder_option.clone())
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.pick_source_folder(cx);
                        })),
                );

            choose_wrap = choose_wrap.child(
                deferred(anchored().snap_to_window().child(div().pt_1().child(popup)))
                    .with_priority(10),
            );
        }

        let mut actions_row = h_flex()
            .gap_2()
            .items_center()
            .flex_wrap()
            .child(choose_wrap)
            .child(
                Button::new("send-offer")
                    .primary()
                    .rounded(px(999.))
                    .icon(IconName::SendHorizontal)
                    .disabled(!can_send)
                    .label(locale.send_file_button.clone())
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.send_offer(cx);
                    })),
            );

        if has_sources {
            actions_row = actions_row.child(
                Button::new("clear-selected-sources")
                    .ghost()
                    .small()
                    .rounded(px(999.))
                    .label(locale.clear_selection_button.clone())
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.clear_selected_sources(cx);
                    })),
            );
        }

        v_flex()
            .gap_3()
            .p_4()
            .rounded(px(12.))
            .bg(theme.popover)
            .border_1()
            .border_color(theme.border)
            .child(queue_box)
            .child(actions_row)
            .into_any_element()
    }

    pub(super) fn render_right_shortcuts(&self, cx: &mut Context<Self>) -> AnyElement {
        let locale = self.locale();
        h_flex()
            .justify_end()
            .gap_2()
            .child(
                Button::new("open-history")
                    .secondary()
                    .small()
                    .rounded(px(8.))
                    .icon(IconName::Clock)
                    .label(locale.history_button.clone())
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.open_history(cx);
                    })),
            )
            .child(
                Button::new("open-contacts")
                    .secondary()
                    .small()
                    .rounded(px(8.))
                    .icon(IconName::ContactRound)
                    .label(locale.contacts_button.clone())
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.open_contacts(cx);
                    })),
            )
            .into_any_element()
    }

    /// Отображает иконку с многострочной всплывающей подсказкой.
    pub(super) fn render_info_tooltip(
        &self,
        id: &'static str,
        hint: impl Into<String>,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let hint = hint.into();
        let theme = cx.theme();
        let fg = theme.foreground;
        let tooltip_style = TooltipStyle {
            popover: theme.popover,
            border: theme.border,
            fg,
            secondary_fg: theme.secondary_foreground,
            font_family: theme.font_family.clone(),
        };

        div()
            .id(id)
            .flex_shrink_0()
            .cursor_pointer()
            .p_0p5()
            .text_color(theme.muted_foreground)
            .hover(|style| style.text_color(fg))
            .child(Icon::new(IconName::Info).with_size(px(16.)))
            .tooltip(move |window, cx| {
                let lines: Vec<String> = hint.split('\n').map(str::to_string).collect();
                build_styled_tooltip(lines, Some(340.), tooltip_style.clone(), window, cx)
            })
            .into_any_element()
    }
}
