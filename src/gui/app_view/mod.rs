//! Главное представление окна Peerly поверх `AppHandle`.

mod components;
mod modals;
mod offer_tree;
mod settings_modal;
#[cfg(test)]
mod tests;
mod transfer_widgets;

pub use offer_tree::{
    OfferFileTree, OfferTreeRow, build_offer_file_tree, compute_progress_percent, format_offer_size,
};

use crate::app::handle::{
    AppCommand, AppHandle, AppSnapshot, PeerInfo, PeerSource, PendingOfferView, SettingsDraft,
    SignalingStatus, TransferDirection, TransferStage, TransferStatusView, build_updated_config,
    parse_contact_entry, validate_direct_peer_address,
};
use crate::app::history::{TransferHistoryEntry, TransferHistoryOutcome, format_utc_timestamp};
use crate::core::toml::config::{CHUNK_SIZE_PRESETS, ContactEntry, FSMode};
use crate::errors::PeerlyError;
use crate::gui::asset_store::APP_ASSET_VERSION;
use crate::gui::i18n::{
    PreparedCustomLocale, UiLocale, format_bytes, format_duration, format_transfer_speed,
    install_custom_locale, prepare_custom_locale_import,
};
use crate::gui::theme::{
    PreparedCustomTheme, ResolvedTheme, install_custom_theme, prepare_custom_theme_import,
};
use gpui_kit::assets::IconName;
use gpui_kit::component::button::{Button, ButtonCustomVariant, ButtonVariants as _};
use gpui_kit::component::input::{Input, InputEvent, InputState};
use gpui_kit::component::tooltip::Tooltip;
use gpui_kit::component::{
    ActiveTheme as _, Disableable as _, Icon, InteractiveElementExt as _, Selectable as _,
    Sizable as _, h_flex, v_flex,
};
use gpui_kit::{
    Animation, AnimationExt as _, AnyElement, AppContext as _, ClipboardItem, Context, Entity,
    ExternalPaths, Focusable as _, FontWeight, InteractiveElement as _, IntoElement, MouseButton,
    ParentElement as _, PathPromptOptions, Render, SharedString, StatefulInteractiveElement as _,
    Styled as _, Subscription, Window, WindowControlArea, anchored, deferred, div, ease_in_out,
    linear_color_stop, linear_gradient, px, relative, rgba,
};
use libp2p::{Multiaddr, PeerId, multiaddr::Protocol};
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;
use uuid::Uuid;

/// Высота встроенной верхней панели окна.
const TITLEBAR_HEIGHT: f32 = 36.0;
/// Единый радиус скругления верхнеуровневых карточек и модальных окон.
const PANEL_RADIUS: f32 = 12.0;
/// Единый радиус скругления внутренних контейнеров и строк списков.
const INNER_BOX_RADIUS: f32 = 8.0;
/// Единая ширина стандартных модальных окон.
const MODAL_WIDTH: f32 = 620.0;
/// Ширина расширенного модального окна настроек (вмещается в минимальное окно `880x620`).
const SETTINGS_MODAL_WIDTH: f32 = 740.0;
/// Единая максимальная высота модальных окон (помещается в минимальное окно `880x620`).
const MODAL_MAX_HEIGHT: f32 = 540.0;
/// Единая высота шапки модального окна.
const MODAL_HEADER_HEIGHT: f32 = 28.0;
/// Единый размер иконки в заголовках модальных окон.
const MODAL_HEADER_ICON_SIZE: f32 = 18.0;
/// Время автоматического скрытия некритичных уведомлений.
const NOTICE_AUTO_DISMISS_DELAY: Duration = Duration::from_secs(12);

/// Уровень важности всплывающего уведомления.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NoticeLevel {
    Info,
    Critical,
}

/// Единственное активное уведомление (новое полностью заменяет предыдущее).
struct ActiveNotice {
    id: u64,
    text: String,
    level: NoticeLevel,
}

/// Тип импортируемого пользовательского ресурса оформления.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CustomAssetKind {
    Theme,
    Locale,
}

/// Подготовленный к установке файл темы или перевода (до подтверждения версии).
#[derive(Clone)]
enum PendingAssetImport {
    Theme(PreparedCustomTheme),
    Locale(Box<PreparedCustomLocale>),
}

impl PendingAssetImport {
    fn kind(&self) -> CustomAssetKind {
        match self {
            Self::Theme(_) => CustomAssetKind::Theme,
            Self::Locale(_) => CustomAssetKind::Locale,
        }
    }

    fn file_name(&self) -> &str {
        match self {
            Self::Theme(prepared) => &prepared.file_name,
            Self::Locale(prepared) => &prepared.file_name,
        }
    }

    fn file_version(&self) -> &str {
        match self {
            Self::Theme(prepared) => &prepared.version,
            Self::Locale(prepared) => &prepared.locale.version,
        }
    }
}

/// Результат копирования и повторного чтения пользовательского `.toml` из папки приложения.
enum InstalledAsset {
    Theme(Box<ResolvedTheme>),
    Locale(Box<UiLocale>),
}

/// Строит плоское дерево файлов для предложения/отчёта из списка элементов или одиночного файла.
pub(super) fn build_tree_from_entries(
    entries: &[crate::app::handle::TransferFileView],
    fallback_name: &str,
    fallback_size: u64,
) -> OfferFileTree {
    if entries.is_empty() {
        build_offer_file_tree(&[(fallback_name, fallback_size)])
    } else {
        let pairs: Vec<(&str, u64)> = entries
            .iter()
            .map(|e| (e.relative_path.as_str(), e.file_size))
            .collect();
        build_offer_file_tree(&pairs)
    }
}

/// Строит карту BLAKE3-хэшей по относительному пути для отчёта о передаче.
pub(super) fn build_report_hashes(
    entries: &[crate::app::handle::TransferFileView],
) -> HashMap<String, String> {
    entries
        .iter()
        .filter(|e| !e.file_hash_hex.is_empty())
        .map(|e| (e.relative_path.clone(), e.file_hash_hex.clone()))
        .collect()
}

/// Разбирает и валидирует прямой `Multiaddr` контакта для подключения.
fn parse_contact_target_addr(raw_addr: &str) -> Result<Multiaddr, String> {
    let address = raw_addr
        .parse::<Multiaddr>()
        .map_err(|err| err.to_string())?;
    validate_direct_peer_address(&address).map_err(|err| err.to_string())?;
    Ok(address)
}

/// Форматирует отображаемое имя пира с учётом псевдонима из адресной книги.
pub(super) fn format_peer_display_name(alias: Option<&str>, peer_id: &str) -> String {
    match alias {
        Some(name) => format!("{name} ({peer_id})"),
        None => peer_id.to_string(),
    }
}

/// Форматирует размер чанка для выпадающего списка настроек (`128 KiB` .. `1024 KiB`).
pub fn format_chunk_size_label(chunk_size: u64, locale: &UiLocale) -> String {
    format!("{} {}", chunk_size / 1024, locale.unit_kib)
}

/// Выбранный пользователем файл или папка в очереди отправки (с заранее кэшированным типом).
#[derive(Debug, Clone, PartialEq, Eq)]
struct SelectedSourceItem {
    path: PathBuf,
    label: String,
    is_dir: bool,
}

/// Извлекает список выбранных путей из результата системного диалога.
fn extract_picked_paths(
    result: Result<gpui_kit::Result<Option<Vec<PathBuf>>>, futures::channel::oneshot::Canceled>,
) -> Result<Option<Vec<PathBuf>>, String> {
    match result {
        Ok(Ok(Some(paths))) => Ok(Some(paths)),
        Ok(Ok(None)) => Ok(None),
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Ok(None),
    }
}

/// Извлекает первый выбранный путь из результата системного диалога, логируя ошибки ОС.
fn extract_picked_path(
    result: Result<gpui_kit::Result<Option<Vec<PathBuf>>>, futures::channel::oneshot::Canceled>,
) -> Result<Option<PathBuf>, String> {
    extract_picked_paths(result).map(|opt| opt.and_then(|v| v.into_iter().next()))
}

/// Вставляет или обновляет тему/перевод по имени без дублирования элементов.
fn upsert_asset_by_name<T>(list: &mut Vec<T>, item: T, name_of: impl Fn(&T) -> &str) -> usize {
    let target_name = name_of(&item);
    if let Some(idx) = list
        .iter()
        .position(|existing| name_of(existing).eq_ignore_ascii_case(target_name))
    {
        list[idx] = item;
        idx
    } else {
        list.push(item);
        list.len() - 1
    }
}

/// Извлекает человекочитаемое имя хоста сервера signaling для шапки окна.
pub fn extract_signaling_host(signaling_url: Option<&str>, fallback: &str) -> String {
    let Some(raw) = signaling_url.map(str::trim).filter(|s| !s.is_empty()) else {
        return fallback.to_string();
    };
    let Ok(parsed) = url::Url::parse(raw) else {
        return fallback.to_string();
    };
    match (parsed.host_str(), parsed.port()) {
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_string(),
        _ => fallback.to_string(),
    }
}

/// Форматирует основной сетевой адрес и источник обнаружения пира.
pub fn format_peer_endpoint(peer: &PeerInfo, locale: &UiLocale) -> String {
    let source_label = match peer.source {
        PeerSource::Mdns => &locale.peer_source_mdns,
        PeerSource::Signaling => &locale.peer_source_signaling,
        PeerSource::Direct => &locale.peer_source_direct,
    };

    let endpoint = preferred_peer_address(peer)
        .map(extract_ip_or_host)
        .filter(|value| !value.is_empty());

    match endpoint {
        Some(host) => format!("{host} ({source_label})"),
        None => format!("({source_label})"),
    }
}

/// Возвращает полный прямой Multiaddr для подключения к пиру (`/…/p2p/<PEER_ID>`).
pub fn format_full_peer_address(peer: &PeerInfo) -> Option<String> {
    let addr = preferred_peer_address(peer)?;
    if matches!(addr.iter().last(), Some(Protocol::P2p(_))) {
        Some(addr.to_string())
    } else {
        Some(addr.clone().with(Protocol::P2p(peer.peer_id)).to_string())
    }
}

fn preferred_peer_address(peer: &PeerInfo) -> Option<&Multiaddr> {
    peer.addresses
        .iter()
        .find(|addr| !is_loopback_multiaddr(addr))
        .or_else(|| peer.addresses.first())
}

fn is_loopback_multiaddr(addr: &Multiaddr) -> bool {
    addr.iter().any(|proto| match proto {
        Protocol::Ip4(ip) => ip.is_loopback(),
        Protocol::Ip6(ip) => ip.is_loopback(),
        _ => false,
    })
}

fn extract_ip_or_host(addr: &Multiaddr) -> String {
    for proto in addr.iter() {
        match proto {
            Protocol::Ip4(ip) => return ip.to_string(),
            Protocol::Ip6(ip) => return ip.to_string(),
            Protocol::Dns(name)
            | Protocol::Dns4(name)
            | Protocol::Dns6(name)
            | Protocol::Dnsaddr(name) => return name.to_string(),
            _ => {}
        }
    }
    addr.to_string()
}

/// Кэш дерева файлов и карты BLAKE3-хэшей для отчёта об активной/завершённой передаче.
pub(super) struct CachedReportTree {
    pub transfer_id: Uuid,
    pub total_bytes: u64,
    pub entry_count: usize,
    pub tree: OfferFileTree,
    pub hashes: HashMap<String, String>,
}

/// Главное представление окна Peerly; хранит только UI-состояние и последний `AppSnapshot`.
pub struct PeerlyView {
    handle: AppHandle,
    app_dir: PathBuf,
    snapshot: AppSnapshot,
    local_peer_id_text: SharedString,
    selected_download_dir: PathBuf,
    connect_input: Entity<InputState>,
    settings_history_limit_input: Entity<InputState>,
    settings_listen_input: Entity<InputState>,
    settings_signaling_input: Entity<InputState>,
    contact_name_input: Entity<InputState>,
    contact_target_input: Entity<InputState>,
    themes: Vec<ResolvedTheme>,
    locales: Vec<UiLocale>,
    _subscriptions: Vec<Subscription>,
    _snapshot_task: gpui_kit::Task<()>,
    _notice_timer: Option<gpui_kit::Task<()>>,
    selected_peer: Option<PeerId>,
    pending_select_peer: Option<PeerId>,
    pending_select_signaling_known: Option<std::collections::HashSet<PeerId>>,
    selected_sources: Vec<SelectedSourceItem>,
    source_menu_open: bool,
    last_reported_transfer_id: Option<Uuid>,
    settings_download_dir: Option<PathBuf>,
    pending_theme_locale_restore: Option<(usize, usize)>,
    pending_asset_import: Option<PendingAssetImport>,
    cached_offer_tree: Option<(Uuid, u64, usize, OfferFileTree)>,
    cached_report_tree: Option<CachedReportTree>,
    settings_error: Option<String>,
    contacts_error: Option<String>,
    active_notice: Option<ActiveNotice>,
    settings_chunk_size: u64,
    next_notice_id: u64,
    last_seen_core_seq: u64,
    settings_theme_index: usize,
    settings_locale_index: usize,
    active_theme_index: usize,
    active_locale_index: usize,
    settings_storage_mode: FSMode,
    menu_open: bool,
    settings_open: bool,
    history_open: bool,
    contacts_open: bool,
    offer_files_open: bool,
    transfer_report_open: bool,
    chunk_dropdown_open: bool,
    settings_allow_insecure_ws: bool,
    needs_placeholder_refresh: bool,
    pending_settings_seq: Option<u64>,
}

impl PeerlyView {
    /// Создаёт представление, запускает подписку на `AppSnapshot` и настраивает поля ввода.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        handle: AppHandle,
        app_dir: PathBuf,
        themes: Vec<ResolvedTheme>,
        active_theme_index: usize,
        locales: Vec<UiLocale>,
        active_locale_index: usize,
        startup_notices: Vec<String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let initial = handle.snapshot();
        let local_peer_id_text: SharedString = initial.local_peer_id.to_string().into();
        let selected_download_dir = initial.default_download_dir.clone();
        let active_locale = locales
            .get(active_locale_index)
            .or_else(|| locales.first())
            .cloned()
            .unwrap_or_default();
        let settings_download_dir = initial.active_config.general.download_dir.clone();
        let settings_storage_mode = initial.active_config.general.app_directory_mode;
        let settings_chunk_size = initial.active_config.network.chunk_size;
        let settings_allow_insecure_ws = initial.active_config.network.allow_insecure_ws;

        let connect_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder(active_locale.connect_placeholder.clone())
        });
        let settings_history_limit_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(active_locale.settings_history_limit_placeholder.clone())
        });
        let settings_listen_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(active_locale.settings_listen_addr_placeholder.clone())
        });
        let settings_signaling_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(active_locale.settings_signaling_url_placeholder.clone())
        });
        let contact_name_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder(active_locale.contact_name_placeholder.clone())
        });
        let contact_target_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(active_locale.contact_target_placeholder.clone())
        });

        let input_sub = cx.subscribe_in(
            &connect_input,
            window,
            |this, _, ev: &InputEvent, window, cx| {
                if matches!(ev, InputEvent::PressEnter { .. }) {
                    this.connect_by_input(window, cx);
                }
            },
        );

        let mut updates = handle.subscribe();
        let snapshot_task = cx.spawn(async move |this, cx| {
            while updates.changed().await.is_ok() {
                let next_snapshot = updates.borrow_and_update().clone();
                let updated = this.update(cx, |view, cx| {
                    view.apply_snapshot(next_snapshot, cx);
                    cx.notify();
                });
                if updated.is_err() {
                    break;
                }
            }
        });

        let initial_notice_seq = initial.last_notice_seq;
        let initial_notice_data = initial
            .last_notice
            .clone()
            .map(|text| (text, initial.last_notice_critical));

        let mut view = Self {
            handle,
            app_dir,
            snapshot: initial,
            local_peer_id_text,
            selected_peer: None,
            pending_select_peer: None,
            pending_select_signaling_known: None,
            selected_sources: Vec::new(),
            source_menu_open: false,
            selected_download_dir,
            connect_input,
            menu_open: false,
            settings_open: false,
            history_open: false,
            contacts_open: false,
            offer_files_open: false,
            transfer_report_open: false,
            last_reported_transfer_id: None,
            settings_download_dir,
            settings_storage_mode,
            settings_chunk_size,
            chunk_dropdown_open: false,
            settings_theme_index: active_theme_index,
            settings_locale_index: active_locale_index,
            settings_history_limit_input,
            settings_listen_input,
            settings_signaling_input,
            settings_allow_insecure_ws,
            settings_error: None,
            pending_settings_seq: None,
            pending_theme_locale_restore: None,
            pending_asset_import: None,
            cached_offer_tree: None,
            cached_report_tree: None,
            contact_name_input,
            contact_target_input,
            contacts_error: None,
            themes,
            active_theme_index,
            locales,
            active_locale_index,
            active_notice: None,
            needs_placeholder_refresh: false,
            next_notice_id: 0,
            last_seen_core_seq: initial_notice_seq,
            _notice_timer: None,
            _subscriptions: vec![input_sub],
            _snapshot_task: snapshot_task,
        };

        view.refresh_offer_tree_cache();

        match (initial_notice_data, startup_notices.is_empty()) {
            (Some((text, critical)), true) => {
                let level = if critical {
                    NoticeLevel::Critical
                } else {
                    NoticeLevel::Info
                };
                view.show_notice(text, level, cx);
            }
            (Some((text, _)), false) => {
                let combined = format!("{text} • {}", startup_notices.join(" • "));
                view.show_notice(combined, NoticeLevel::Critical, cx);
            }
            (None, false) => {
                view.show_notice(startup_notices.join(" • "), NoticeLevel::Critical, cx);
            }
            (None, true) => {}
        }

        view
    }

    fn locale(&self) -> &UiLocale {
        self.locales
            .get(self.active_locale_index)
            .or_else(|| self.locales.first())
            .unwrap_or(&BUILTIN_LOCALE)
    }

    fn current_theme(&self) -> ResolvedTheme {
        self.themes
            .get(self.active_theme_index)
            .cloned()
            .unwrap_or_else(ResolvedTheme::dark_default)
    }

    /// Возвращает имя контакта для указанного `PeerId`, если оно задано.
    fn contact_name_for_peer(&self, peer_id_str: &str) -> Option<&str> {
        self.snapshot
            .active_config
            .contacts
            .iter()
            .find(|c| c.peer_id == peer_id_str)
            .map(|c| c.name.as_str())
    }

    /// Возвращает `alias (peer_id)` при наличии контакта или исходный `peer_id`.
    pub(super) fn format_peer_label(&self, peer_id_str: &str) -> String {
        format_peer_display_name(self.contact_name_for_peer(peer_id_str), peer_id_str)
    }

    /// Показывает уведомление в правой нижней панели с авто-скрытием для `Info`.
    fn show_notice(&mut self, text: impl Into<String>, level: NoticeLevel, cx: &mut Context<Self>) {
        self.next_notice_id = self.next_notice_id.wrapping_add(1);
        let notice_id = self.next_notice_id;
        self.active_notice = Some(ActiveNotice {
            id: notice_id,
            text: text.into(),
            level,
        });

        // Предыдущая задача таймера отменяется при замене; критичные уведомления не автоскрываются.
        self._notice_timer = match level {
            NoticeLevel::Critical => None,
            NoticeLevel::Info => Some(cx.spawn(async move |this, cx| {
                cx.background_executor()
                    .timer(NOTICE_AUTO_DISMISS_DELAY)
                    .await;
                let _ = this.update(cx, |view, cx| {
                    if view
                        .active_notice
                        .as_ref()
                        .is_some_and(|notice| notice.id == notice_id)
                    {
                        view.active_notice = None;
                        view._notice_timer = None;
                        cx.notify();
                    }
                });
            })),
        };
        cx.notify();
    }

    fn clear_notice(&mut self, cx: &mut Context<Self>) {
        if self.active_notice.take().is_some() || self._notice_timer.take().is_some() {
            cx.notify();
        }
    }

    fn apply_snapshot(&mut self, next: AppSnapshot, cx: &mut Context<Self>) {
        let prev_default_dir = self.snapshot.default_download_dir.clone();
        self.snapshot = next;
        if self.selected_download_dir == prev_default_dir {
            self.selected_download_dir = self.snapshot.default_download_dir.clone();
        }

        let core_notice_changed = self.snapshot.last_notice_seq != self.last_seen_core_seq;
        if let Some(baseline_seq) = self.pending_settings_seq
            && self.snapshot.settings_save_seq != baseline_seq
        {
            self.pending_settings_seq = None;
            if core_notice_changed && let Some(err) = self.snapshot.last_notice.clone() {
                self.last_seen_core_seq = self.snapshot.last_notice_seq;
                self.settings_error = Some(err);
                if let Some((prev_theme, prev_locale)) = self.pending_theme_locale_restore.take() {
                    if self.active_theme_index != prev_theme && prev_theme < self.themes.len() {
                        self.active_theme_index = prev_theme;
                        self.current_theme().apply(cx);
                    }
                    if self.active_locale_index != prev_locale && prev_locale < self.locales.len() {
                        self.active_locale_index = prev_locale;
                    }
                }
            } else {
                self.pending_theme_locale_restore = None;
                self.settings_open = false;
                self.settings_error = None;
                let saved_text = self.locale().settings_saved_notice.clone();
                self.show_notice(saved_text, NoticeLevel::Info, cx);
            }
        } else if core_notice_changed {
            self.last_seen_core_seq = self.snapshot.last_notice_seq;
            if let Some(text) = self.snapshot.last_notice.clone() {
                let level = if self.snapshot.last_notice_critical {
                    NoticeLevel::Critical
                } else {
                    NoticeLevel::Info
                };
                self.show_notice(text, level, cx);
            } else {
                self.clear_notice(cx);
            }
        }

        if self.snapshot.pending_offer.is_none() {
            self.offer_files_open = false;
        }

        match &self.snapshot.active_transfer {
            Some(transfer)
                if transfer.direction == TransferDirection::Incoming
                    && transfer.stage == TransferStage::Completed =>
            {
                if self.last_reported_transfer_id != Some(transfer.transfer_id) {
                    self.last_reported_transfer_id = Some(transfer.transfer_id);
                    self.close_all_overlays();
                    self.transfer_report_open = true;
                }
            }
            Some(transfer) => {
                if self.last_reported_transfer_id != Some(transfer.transfer_id) {
                    self.transfer_report_open = false;
                }
            }
            None => {
                self.transfer_report_open = false;
            }
        }

        if let Some(known_before) = self.pending_select_signaling_known.as_ref()
            && let Some(new_sig_peer) =
                self.snapshot.peers.iter().find(|p| {
                    p.source == PeerSource::Signaling && !known_before.contains(&p.peer_id)
                })
        {
            self.selected_peer = Some(new_sig_peer.peer_id);
            self.pending_select_signaling_known = None;
        }

        if let Some(pending_peer) = self.pending_select_peer
            && self
                .snapshot
                .peers
                .iter()
                .any(|p| p.peer_id == pending_peer)
        {
            self.selected_peer = Some(pending_peer);
            self.pending_select_peer = None;
        }

        if let Some(selected) = self.selected_peer {
            let still_in_list = self.snapshot.peers.iter().any(|p| p.peer_id == selected);
            let in_active_transfer = self
                .snapshot
                .active_transfer
                .as_ref()
                .is_some_and(|t| t.peer_id == selected && !t.stage.is_terminal());

            if !still_in_list && !in_active_transfer {
                self.selected_peer = None;
            }
        }

        self.refresh_offer_tree_cache();
    }

    /// Перестраивает кэши деревьев предложения и отчёта раздельно при смене `transfer_id`, размера или числа файлов.
    fn refresh_offer_tree_cache(&mut self) {
        if let Some(offer) = self.snapshot.pending_offer.as_ref() {
            let tid = offer.transfer_id;
            let size = offer.file_size;
            let count = offer.entries.len().max(1);
            let up_to_date = self.cached_offer_tree.as_ref().is_some_and(
                |(cached_id, cached_size, cached_count, _)| {
                    *cached_id == tid && *cached_size == size && *cached_count == count
                },
            );
            if !up_to_date {
                let tree = build_tree_from_entries(&offer.entries, offer.file_name.as_str(), size);
                self.cached_offer_tree = Some((tid, size, count, tree));
            }
        } else {
            self.cached_offer_tree = None;
        }

        if let Some(transfer) = self.snapshot.active_transfer.as_ref() {
            let tid = transfer.transfer_id;
            let size = transfer.total_bytes;
            let count = transfer.entries.len().max(1);
            let up_to_date = self.cached_report_tree.as_ref().is_some_and(|cached| {
                cached.transfer_id == tid
                    && cached.total_bytes == size
                    && cached.entry_count == count
            });
            if !up_to_date {
                let tree =
                    build_tree_from_entries(&transfer.entries, transfer.file_name.as_str(), size);
                let hashes = build_report_hashes(&transfer.entries);
                self.cached_report_tree = Some(CachedReportTree {
                    transfer_id: tid,
                    total_bytes: size,
                    entry_count: count,
                    tree,
                    hashes,
                });
            }
        } else {
            self.cached_report_tree = None;
        }
    }

    fn send_command(&mut self, command: AppCommand, cx: &mut Context<Self>) {
        if let Err(err) = self.handle.try_send(command) {
            self.show_notice(err.to_string(), NoticeLevel::Critical, cx);
        }
    }

    fn close_all_overlays(&mut self) {
        self.menu_open = false;
        self.source_menu_open = false;
        self.settings_open = false;
        self.chunk_dropdown_open = false;
        self.pending_asset_import = None;
        self.history_open = false;
        self.contacts_open = false;
        self.transfer_report_open = false;
        self.settings_error = None;
        self.contacts_error = None;
    }

    fn cycle_theme(&mut self, cx: &mut Context<Self>) {
        if self.themes.is_empty() {
            return;
        }
        self.active_theme_index = (self.active_theme_index + 1) % self.themes.len();
        let theme = self.current_theme();
        theme.apply(cx);
        self.send_command(AppCommand::SetTheme(theme.name), cx);
        cx.notify();
    }

    fn refresh_input_placeholders(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let locale = self.locale().clone();
        self.connect_input.update(cx, |input, cx| {
            input.set_placeholder(locale.connect_placeholder.clone(), window, cx);
        });
        self.settings_history_limit_input.update(cx, |input, cx| {
            input.set_placeholder(
                locale.settings_history_limit_placeholder.clone(),
                window,
                cx,
            );
        });
        self.settings_listen_input.update(cx, |input, cx| {
            input.set_placeholder(locale.settings_listen_addr_placeholder.clone(), window, cx);
        });
        self.settings_signaling_input.update(cx, |input, cx| {
            input.set_placeholder(
                locale.settings_signaling_url_placeholder.clone(),
                window,
                cx,
            );
        });
        self.contact_name_input.update(cx, |input, cx| {
            input.set_placeholder(locale.contact_name_placeholder.clone(), window, cx);
        });
        self.contact_target_input.update(cx, |input, cx| {
            input.set_placeholder(locale.contact_target_placeholder.clone(), window, cx);
        });
    }

    /// Переключает активную локализацию интерфейса, обновляет placeholder'ы и сохраняет выбор в конфиге.
    fn cycle_locale(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.locales.is_empty() {
            return;
        }
        self.active_locale_index = (self.active_locale_index + 1) % self.locales.len();
        self.refresh_input_placeholders(window, cx);
        let locale_name = self.locale().name.to_string();
        self.send_command(AppCommand::SetLocale(locale_name), cx);
        cx.notify();
    }

    fn open_settings(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.close_all_overlays();
        let cfg = self.snapshot.active_config.clone();
        let locale = self.locale().clone();
        self.settings_download_dir = cfg.general.download_dir.clone();
        self.settings_storage_mode = cfg.general.app_directory_mode;
        self.settings_chunk_size = cfg.network.chunk_size;
        self.settings_theme_index = self.active_theme_index;
        self.settings_locale_index = self.active_locale_index;
        self.settings_allow_insecure_ws = cfg.network.allow_insecure_ws;
        self.settings_error = None;
        self.pending_settings_seq = None;

        let history_limit_val = if cfg.general.history_limit == 0 {
            String::new()
        } else {
            cfg.general.history_limit.to_string()
        };
        let listen_val = cfg.network.listen_addr.unwrap_or_default();
        let sig_val = cfg.network.signaling_url.unwrap_or_default();
        self.settings_history_limit_input.update(cx, |input, cx| {
            input.set_placeholder(
                locale.settings_history_limit_placeholder.clone(),
                window,
                cx,
            );
            input.set_value(history_limit_val, window, cx);
        });
        self.settings_listen_input.update(cx, |input, cx| {
            input.set_placeholder(locale.settings_listen_addr_placeholder.clone(), window, cx);
            input.set_value(listen_val, window, cx);
        });
        self.settings_signaling_input.update(cx, |input, cx| {
            input.set_placeholder(locale.settings_signaling_url_placeholder, window, cx);
            input.set_value(sig_val, window, cx);
        });

        self.settings_open = true;
        cx.notify();
    }

    fn open_history(&mut self, cx: &mut Context<Self>) {
        self.close_all_overlays();
        self.history_open = true;
        cx.notify();
    }

    fn open_contacts(&mut self, cx: &mut Context<Self>) {
        self.close_all_overlays();
        self.contacts_error = None;
        self.contacts_open = true;
        cx.notify();
    }

    fn fill_contact_from_selected(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(peer_id) = self.selected_peer else {
            return;
        };
        let target_value = self
            .snapshot
            .peers
            .iter()
            .find(|p| p.peer_id == peer_id)
            .and_then(format_full_peer_address)
            .unwrap_or_else(|| peer_id.to_string());

        self.contact_target_input.update(cx, |input, cx| {
            input.set_value(target_value, window, cx);
        });
        self.contacts_error = None;
        cx.notify();
    }

    fn add_contact(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let name = self.contact_name_input.read(cx).value().to_string();
        let target = self.contact_target_input.read(cx).value().to_string();
        let entry = match parse_contact_entry(&name, &target) {
            Ok(entry) => entry,
            Err(err) => {
                self.contacts_error = Some(err.to_string());
                cx.notify();
                return;
            }
        };

        let duplicate = self
            .snapshot
            .active_config
            .contacts
            .iter()
            .any(|existing| existing.peer_id == entry.peer_id);
        if duplicate {
            self.contacts_error = Some(format!(
                "{}: {}",
                self.locale().contact_invalid_peer_id_notice,
                entry.peer_id
            ));
            cx.notify();
            return;
        }

        self.contacts_error = None;
        self.contact_name_input.update(cx, |input, cx| {
            input.set_value(String::new(), window, cx);
        });
        self.contact_target_input.update(cx, |input, cx| {
            input.set_value(String::new(), window, cx);
        });
        let saved_notice = self.locale().contact_saved_notice.clone();
        self.show_notice(saved_notice, NoticeLevel::Info, cx);
        self.send_command(AppCommand::AddContact(entry), cx);
    }

    fn remove_contact(&mut self, peer_id: &str, cx: &mut Context<Self>) {
        self.contacts_error = None;
        let saved_notice = self.locale().contact_saved_notice.clone();
        self.show_notice(saved_notice, NoticeLevel::Info, cx);
        self.send_command(
            AppCommand::RemoveContact {
                peer_id: peer_id.to_string(),
            },
            cx,
        );
    }

    /// Выбирает обнаруженный контакт или инициирует прямое подключение по сохранённому адресу.
    fn activate_contact(&mut self, entry: &ContactEntry, cx: &mut Context<Self>) {
        let Ok(peer_id) = entry.peer_id.parse::<PeerId>() else {
            self.contacts_error = Some(self.locale().contact_invalid_peer_id_notice.to_string());
            cx.notify();
            return;
        };

        if let Some(peer) = self.snapshot.peers.iter().find(|p| p.peer_id == peer_id) {
            if !peer.is_connected
                && let Some(raw_addr) = entry.address.as_deref()
            {
                let address = match parse_contact_target_addr(raw_addr) {
                    Ok(addr) => addr,
                    Err(err) => {
                        self.contacts_error = Some(err);
                        cx.notify();
                        return;
                    }
                };
                self.send_command(AppCommand::ConnectPeer { address }, cx);
            }
            self.selected_peer = Some(peer_id);
            self.contacts_open = false;
            cx.notify();
            return;
        }

        let Some(raw_addr) = entry.address.as_deref() else {
            self.contacts_error = Some(self.locale().contact_no_address_notice.to_string());
            cx.notify();
            return;
        };
        let address = match parse_contact_target_addr(raw_addr) {
            Ok(addr) => addr,
            Err(err) => {
                self.contacts_error = Some(err);
                cx.notify();
                return;
            }
        };

        self.pending_select_peer = Some(peer_id);
        self.contacts_open = false;
        let connecting_notice = self.locale().contact_connecting_notice.clone();
        self.show_notice(connecting_notice, NoticeLevel::Info, cx);
        self.send_command(AppCommand::ConnectPeer { address }, cx);
    }

    /// Открывает системный диалог выбора одного файла или каталога и передаёт результат в обработчик.
    fn pick_single_path(
        &mut self,
        files: bool,
        directories: bool,
        prompt: impl Into<gpui_kit::SharedString>,
        on_pick: impl FnOnce(&mut Self, PathBuf, &mut Context<Self>) + 'static,
        on_err: impl FnOnce(&mut Self, String, &mut Context<Self>) + 'static,
        cx: &mut Context<Self>,
    ) {
        let receiver = cx.prompt_for_paths(PathPromptOptions {
            files,
            directories,
            multiple: false,
            prompt: Some(prompt.into()),
        });

        cx.spawn(
            async move |this, cx| match extract_picked_path(receiver.await) {
                Ok(Some(path)) => {
                    let _ = this.update(cx, |view, cx| {
                        on_pick(view, path, cx);
                    });
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(%err, "Path picker dialog failed");
                    let _ = this.update(cx, |view, cx| {
                        on_err(view, err, cx);
                    });
                }
            },
        )
        .detach();
    }

    fn pick_settings_download_folder(&mut self, cx: &mut Context<Self>) {
        let prompt = self.locale().choose_folder_button.clone();
        self.pick_single_path(
            false,
            true,
            prompt,
            |view, dir, cx| {
                view.settings_download_dir = Some(dir);
                view.settings_error = None;
                cx.notify();
            },
            |view, err, cx| {
                view.settings_error = Some(err);
                cx.notify();
            },
            cx,
        );
    }

    /// Создаёт при необходимости и открывает системным файловым менеджером подкаталог приложения.
    fn open_app_subdir(&mut self, subdir: &str, cx: &mut Context<Self>) {
        let dir = self.app_dir.join(subdir);
        let dir_for_create = dir.clone();
        cx.spawn(async move |this, cx| {
            let create_res = cx
                .background_executor()
                .spawn(async move { std::fs::create_dir_all(&dir_for_create) })
                .await;
            match create_res {
                Ok(()) => {
                    cx.update(|cx| {
                        cx.reveal_path(&dir);
                    });
                }
                Err(err) => {
                    tracing::warn!(%err, path = %dir.display(), "Failed to create directory");
                    let _ = this.update(cx, |view, cx| {
                        view.show_notice(err.to_string(), NoticeLevel::Critical, cx);
                    });
                }
            }
        })
        .detach();
    }

    fn pick_custom_asset(&mut self, kind: CustomAssetKind, cx: &mut Context<Self>) {
        let prompt = match kind {
            CustomAssetKind::Theme => self.locale().settings_import_theme_tooltip.clone(),
            CustomAssetKind::Locale => self.locale().settings_import_locale_tooltip.clone(),
        };
        let receiver = cx.prompt_for_paths(PathPromptOptions {
            files: true,
            directories: false,
            multiple: false,
            prompt: Some(prompt),
        });

        cx.spawn(async move |this, cx| {
            let path = match extract_picked_path(receiver.await) {
                Ok(Some(path)) => path,
                Ok(None) => return,
                Err(err) => {
                    tracing::warn!(%err, "Asset file picker failed");
                    let _ = this.update(cx, |view, cx| {
                        let msg = format!("{}: {err}", view.locale().asset_import_failed_prefix);
                        view.show_notice(msg, NoticeLevel::Critical, cx);
                    });
                    return;
                }
            };

            let prepared_res = cx
                .background_executor()
                .spawn(async move {
                    match kind {
                        CustomAssetKind::Theme => {
                            prepare_custom_theme_import(&path).map(PendingAssetImport::Theme)
                        }
                        CustomAssetKind::Locale => prepare_custom_locale_import(&path)
                            .map(|prepared| PendingAssetImport::Locale(Box::new(prepared))),
                    }
                })
                .await;

            let _ = this.update(cx, |view, cx| match prepared_res {
                Ok(pending) => {
                    if pending.file_version() != APP_ASSET_VERSION {
                        view.pending_asset_import = Some(pending);
                        cx.notify();
                    } else {
                        view.install_and_apply_asset(pending, cx);
                    }
                }
                Err(err) => {
                    tracing::warn!(%err, "Refused to load custom TOML asset");
                    let msg = format!("{}: {err}", view.locale().asset_import_failed_prefix);
                    if view.settings_open {
                        view.settings_error = Some(msg.clone());
                    }
                    view.show_notice(msg, NoticeLevel::Critical, cx);
                }
            });
        })
        .detach();
    }

    fn confirm_pending_asset_import(&mut self, cx: &mut Context<Self>) {
        let Some(pending) = self.pending_asset_import.take() else {
            return;
        };
        self.install_and_apply_asset(pending, cx);
        cx.notify();
    }

    fn install_and_apply_asset(&mut self, pending: PendingAssetImport, cx: &mut Context<Self>) {
        let kind = pending.kind();
        let target_dir = match kind {
            CustomAssetKind::Theme => self.app_dir.join("themes"),
            CustomAssetKind::Locale => self.app_dir.join("locales"),
        };

        cx.spawn(async move |this, cx| {
            let install_res = cx
                .background_executor()
                .spawn(async move {
                    match pending {
                        PendingAssetImport::Theme(prepared) => {
                            let (_, theme) = install_custom_theme(&prepared, &target_dir)?;
                            Ok(InstalledAsset::Theme(Box::new(theme)))
                        }
                        PendingAssetImport::Locale(prepared) => {
                            let (_, locale) = install_custom_locale(&prepared, &target_dir)?;
                            Ok(InstalledAsset::Locale(Box::new(locale)))
                        }
                    }
                })
                .await;

            let _ = this.update(cx, |view, cx| {
                view.finish_asset_install(kind, install_res, cx);
            });
        })
        .detach();
    }

    /// Завершает импорт пользовательской темы или локали, обновляя выбор UI и откат при ошибке.
    fn finish_asset_install(
        &mut self,
        kind: CustomAssetKind,
        result: Result<InstalledAsset, PeerlyError>,
        cx: &mut Context<Self>,
    ) {
        match result {
            Ok(InstalledAsset::Theme(theme)) => {
                let theme = *theme;
                let name = theme.name.clone();
                let idx = upsert_asset_by_name(&mut self.themes, theme, |t| &t.name);
                self.settings_theme_index = idx;
                self.active_theme_index = idx;
                self.current_theme().apply(cx);
                self.settings_error = None;
                self.send_command(AppCommand::SetTheme(name.clone()), cx);

                let notice = format!("{}: {name}", self.locale().asset_imported_notice);
                self.show_notice(notice, NoticeLevel::Info, cx);
            }
            Ok(InstalledAsset::Locale(locale)) => {
                let locale = *locale;
                let name = locale.name.to_string();
                let idx = upsert_asset_by_name(&mut self.locales, locale, |l| l.name.as_ref());
                self.settings_locale_index = idx;
                self.active_locale_index = idx;
                self.needs_placeholder_refresh = true;
                self.settings_error = None;
                self.send_command(AppCommand::SetLocale(name.clone()), cx);

                let notice = format!("{}: {name}", self.locale().asset_imported_notice);
                self.show_notice(notice, NoticeLevel::Info, cx);
            }
            Err(err) => {
                tracing::error!(%err, "Failed to install or reload custom asset; falling back to default");
                match kind {
                    CustomAssetKind::Theme => {
                        self.settings_theme_index = 0;
                        self.active_theme_index = 0;
                        self.current_theme().apply(cx);
                    }
                    CustomAssetKind::Locale => {
                        self.settings_locale_index = 0;
                        self.active_locale_index = 0;
                    }
                }
                let msg = format!("{}: {err}", self.locale().asset_import_failed_prefix);
                if self.settings_open {
                    self.settings_error = Some(msg.clone());
                }
                self.show_notice(msg, NoticeLevel::Critical, cx);
            }
        }
    }

    fn save_settings(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let history_limit_raw = self
            .settings_history_limit_input
            .read(cx)
            .value()
            .to_string();
        let listen_raw = self.settings_listen_input.read(cx).value().to_string();
        let signaling_raw = self.settings_signaling_input.read(cx).value().to_string();
        let selected_theme_name = self
            .themes
            .get(self.settings_theme_index)
            .map(|t| t.name.clone())
            .or_else(|| self.snapshot.active_config.general.theme.clone());
        let selected_locale_name = self
            .locales
            .get(self.settings_locale_index)
            .map(|l| l.name.to_string())
            .or_else(|| self.snapshot.active_config.general.locale.clone());
        let draft = SettingsDraft {
            download_dir: self.settings_download_dir.clone(),
            theme_name: selected_theme_name,
            locale_name: selected_locale_name,
            history_limit_raw,
            listen_raw,
            signaling_raw,
            chunk_size: self.settings_chunk_size,
            storage_mode: self.settings_storage_mode,
            allow_insecure_ws: self.settings_allow_insecure_ws,
        };
        if let Err(err) = build_updated_config(&self.snapshot.active_config, &draft) {
            self.settings_error = Some(err.to_string());
            cx.notify();
            return;
        }

        self.pending_theme_locale_restore =
            Some((self.active_theme_index, self.active_locale_index));
        if !self.themes.is_empty() && self.active_theme_index != self.settings_theme_index {
            self.active_theme_index = self.settings_theme_index % self.themes.len();
            self.current_theme().apply(cx);
        }
        if !self.locales.is_empty() && self.active_locale_index != self.settings_locale_index {
            self.active_locale_index = self.settings_locale_index % self.locales.len();
            self.refresh_input_placeholders(window, cx);
        }

        self.settings_error = None;
        self.pending_settings_seq = Some(self.snapshot.settings_save_seq);
        self.send_command(AppCommand::UpdateSettings(draft), cx);
    }

    fn copy_text(&mut self, text: String, cx: &mut Context<Self>) {
        cx.write_to_clipboard(ClipboardItem::new_string(text));
        let copied_notice = self.locale().copied_notice.clone();
        self.show_notice(copied_notice, NoticeLevel::Info, cx);
    }

    fn connect_by_input(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self
            .connect_input
            .read(cx)
            .focus_handle(cx)
            .is_focused(window)
        {
            window.blur(cx);
        }

        let raw = self.connect_input.read(cx).value().trim().to_string();
        if raw.is_empty() {
            return;
        }

        if signaling_proto::looks_like_registration_code(&raw) {
            self.pending_select_signaling_known =
                Some(self.snapshot.peers.iter().map(|p| p.peer_id).collect());
            self.clear_notice(cx);
            self.send_command(AppCommand::ConnectByCode { code: raw }, cx);
            return;
        }

        let address: Multiaddr = match raw.parse() {
            Ok(addr) => addr,
            Err(err) => {
                let text = format!("{}: {err}", self.locale().invalid_address_notice);
                self.show_notice(text, NoticeLevel::Critical, cx);
                return;
            }
        };

        if let Err(err) = validate_direct_peer_address(&address) {
            self.show_notice(err.to_string(), NoticeLevel::Critical, cx);
            return;
        }

        if let Some(Protocol::P2p(peer_id)) = address.iter().last() {
            self.pending_select_peer = Some(peer_id);
        }
        self.clear_notice(cx);
        self.send_command(AppCommand::ConnectPeer { address }, cx);
    }

    fn pick_source_files(&mut self, cx: &mut Context<Self>) {
        self.source_menu_open = false;
        let prompt = self.locale().choose_files_option.clone();
        let receiver = cx.prompt_for_paths(PathPromptOptions {
            files: true,
            directories: false,
            multiple: true,
            prompt: Some(prompt),
        });
        self.spawn_source_picker_task(receiver, cx);
    }

    fn pick_source_folder(&mut self, cx: &mut Context<Self>) {
        self.source_menu_open = false;
        let prompt = self.locale().choose_folder_option.clone();
        let receiver = cx.prompt_for_paths(PathPromptOptions {
            files: false,
            directories: true,
            multiple: false,
            prompt: Some(prompt),
        });
        self.spawn_source_picker_task(receiver, cx);
    }

    fn spawn_source_picker_task(
        &mut self,
        receiver: futures::channel::oneshot::Receiver<gpui_kit::Result<Option<Vec<PathBuf>>>>,
        cx: &mut Context<Self>,
    ) {
        cx.spawn(
            async move |this, cx| match extract_picked_paths(receiver.await) {
                Ok(Some(paths)) if !paths.is_empty() => {
                    let _ = this.update(cx, |view, cx| {
                        view.enqueue_source_paths(paths, cx);
                    });
                }
                Ok(Some(_)) | Ok(None) => {}
                Err(err) => {
                    tracing::warn!(%err, "Source picker dialog failed");
                    let _ = this.update(cx, |view, cx| {
                        view.show_notice(err, NoticeLevel::Critical, cx);
                    });
                }
            },
        )
        .detach();
    }

    fn enqueue_source_paths(&mut self, paths: Vec<PathBuf>, cx: &mut Context<Self>) {
        self.source_menu_open = false;
        cx.spawn(async move |this, cx| {
            let classified = cx
                .background_executor()
                .spawn(async move {
                    let mut items = Vec::with_capacity(paths.len());
                    let mut errors = Vec::new();
                    for path in paths {
                        let meta = match std::fs::metadata(&path) {
                            Ok(meta) => meta,
                            Err(err) => {
                                tracing::warn!(%err, path = %path.display(), "Skipping unreadable selected path");
                                errors.push(format!("{}: {err}", path.display()));
                                continue;
                            }
                        };
                        let is_dir = meta.is_dir();
                        let label = path
                            .file_name()
                            .and_then(|s| s.to_str())
                            .filter(|s| !s.is_empty())
                            .map_or_else(|| path.display().to_string(), str::to_string);
                        items.push(SelectedSourceItem {
                            path,
                            label,
                            is_dir,
                        });
                    }
                    (items, errors)
                })
                .await;

            let _ = this.update(cx, |view, cx| {
                let (items, errors) = classified;
                if let Some(first_err) = errors.first() {
                    view.show_notice(first_err.clone(), NoticeLevel::Critical, cx);
                }
                for item in items {
                    if !view
                        .selected_sources
                        .iter()
                        .any(|existing| existing.path == item.path)
                    {
                        view.selected_sources.push(item);
                    }
                }
                view.clear_notice(cx);
                cx.notify();
            });
        })
        .detach();
    }

    fn remove_source_at(&mut self, idx: usize, cx: &mut Context<Self>) {
        if idx < self.selected_sources.len() {
            self.selected_sources.remove(idx);
            cx.notify();
        }
    }

    fn clear_selected_sources(&mut self, cx: &mut Context<Self>) {
        if !self.selected_sources.is_empty() {
            self.selected_sources.clear();
            cx.notify();
        }
    }

    fn pick_destination_folder(&mut self, cx: &mut Context<Self>) {
        let prompt = self.locale().choose_folder_button.clone();
        self.pick_single_path(
            false,
            true,
            prompt,
            |view, dir, cx| {
                view.selected_download_dir = dir;
                view.clear_notice(cx);
                cx.notify();
            },
            |view, err, cx| {
                view.show_notice(err, NoticeLevel::Critical, cx);
            },
            cx,
        );
    }

    fn send_offer(&mut self, cx: &mut Context<Self>) {
        let Some(peer_id) = self.selected_peer else {
            return;
        };
        if self.selected_sources.is_empty() {
            return;
        }
        let source_paths: Vec<PathBuf> = self
            .selected_sources
            .iter()
            .map(|item| item.path.clone())
            .collect();
        self.source_menu_open = false;
        self.clear_notice(cx);
        self.send_command(
            AppCommand::OfferPaths {
                peer_id,
                source_paths,
            },
            cx,
        );
    }
}

/// Локальный статический fallback на случай пустого списка локализаций.
static BUILTIN_LOCALE: std::sync::LazyLock<UiLocale> =
    std::sync::LazyLock::new(UiLocale::russian_default);

impl Render for PeerlyView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if self.needs_placeholder_refresh {
            self.needs_placeholder_refresh = false;
            self.refresh_input_placeholders(window, cx);
        }

        let (bg, fg, popover, border, danger, muted_fg, font_family) = {
            let theme = cx.theme();
            (
                theme.background,
                theme.foreground,
                theme.popover,
                theme.border,
                theme.danger,
                theme.muted_foreground,
                theme.font_family.clone(),
            )
        };

        let mut right_top = v_flex()
            .gap_3()
            .min_w_0()
            .child(self.render_send_card(cx))
            .child(self.render_right_shortcuts(cx));

        if let Some(transfer) = self.snapshot.active_transfer.as_ref() {
            right_top = right_top.child(self.render_transfer_card(transfer, cx));
        }

        let mut right_column = v_flex()
            .flex_1()
            .min_w_0()
            .min_h_0()
            .justify_between()
            .gap_3()
            .child(right_top);

        if let Some(notice) = &self.active_notice {
            let notice_border = match notice.level {
                NoticeLevel::Critical => danger,
                NoticeLevel::Info => border,
            };
            right_column = right_column.child(
                h_flex()
                    .items_center()
                    .justify_between()
                    .gap_2()
                    .px_4()
                    .py_3()
                    .rounded(px(PANEL_RADIUS))
                    .bg(popover)
                    .border_1()
                    .border_color(notice_border)
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .text_xs()
                            .text_color(fg)
                            .child(notice.text.clone()),
                    )
                    .child(
                        Button::new("dismiss-ui-notice")
                            .ghost()
                            .xsmall()
                            .icon(IconName::Close)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.clear_notice(cx);
                            })),
                    ),
            );
        }

        let local_peer = self.local_peer_id_text.clone();
        let peer_for_copy = local_peer.to_string();

        let content = v_flex()
            .flex_1()
            .min_h_0()
            .p_4()
            .gap_3()
            .child(self.render_network_card(cx))
            .child(
                h_flex()
                    .flex_1()
                    .min_h_0()
                    .gap_3()
                    .items_stretch()
                    .child(self.render_peers_panel(cx))
                    .child(right_column),
            )
            .child(
                h_flex().justify_center().items_center().child(
                    div()
                        .id("copy-footer-peer-id")
                        .cursor_pointer()
                        .text_xs()
                        .text_color(muted_fg)
                        .hover(|style| style.text_color(fg))
                        .child(local_peer)
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.copy_text(peer_for_copy.clone(), cx);
                        })),
                ),
            );

        let mut root = v_flex()
            .relative()
            .size_full()
            .font_family(font_family)
            .bg(bg)
            .text_color(fg)
            .on_drop(cx.listener(|this, dropped: &ExternalPaths, _, cx| {
                let paths = dropped.paths().to_vec();
                if !paths.is_empty() {
                    this.enqueue_source_paths(paths, cx);
                }
            }))
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, window, cx| {
                    if this.menu_open || this.source_menu_open {
                        this.menu_open = false;
                        this.source_menu_open = false;
                        cx.notify();
                    }
                    if this
                        .connect_input
                        .read(cx)
                        .focus_handle(cx)
                        .is_focused(window)
                    {
                        window.blur(cx);
                    }
                }),
            )
            .child(self.render_title_bar(cx))
            .child(content);

        if self.menu_open {
            root = root.child(self.render_menu_dropdown(cx));
        }
        if self.history_open {
            root = root.child(self.render_history_modal(cx));
        }
        if self.contacts_open {
            root = root.child(self.render_contacts_modal(cx));
        }
        if self.settings_open {
            root = root.child(self.render_settings_modal(cx));
        }
        if let Some(pending) = self.pending_asset_import.as_ref() {
            root = root.child(self.render_asset_version_modal(pending, cx));
        }
        if let Some(offer) = self.snapshot.pending_offer.as_ref() {
            root = root.child(self.render_pending_offer(offer, cx));
            if self.offer_files_open {
                root = root.child(self.render_offer_files_modal(offer, cx));
            }
        }
        if self.transfer_report_open
            && let Some(transfer) = self.snapshot.active_transfer.as_ref()
        {
            root = root.child(self.render_transfer_report_modal(transfer, cx));
        }

        root
    }
}
