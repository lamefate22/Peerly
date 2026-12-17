//! Графический интерфейс Peerly на базе GPUI и GPUI-Kit.

pub mod app_view;
pub mod asset_store;
pub mod i18n;
pub mod theme;

use crate::app::handle::AppHandle;
use crate::core::toml::config::Config;
use app_view::PeerlyView;
use gpui_kit::assets::{Assets, icon_assets};
use gpui_kit::component::TitleBar;
use gpui_kit::{
    AppContext as _, AssetSource, Result as GpuiResult, SharedString, TitlebarOptions,
    WindowBounds, WindowOptions, px, size,
};
use i18n::{UiLocale, discover_locales};
use std::borrow::Cow;
use std::path::Path;
use theme::{ResolvedTheme, discover_themes};

icon_assets!(
    ExtraIconAssets,
    [
        ArrowUpRight,
        Clock,
        CloudDownload,
        ContactRound,
        Download,
        FilePlus,
        Files,
        Info,
        RotateCcw,
        SendHorizontal,
        Share2,
        ShieldAlert,
        ShieldCheck,
        ShieldOff,
        UserPlus,
    ]
);

/// Композитный источник ассетов GUI: дополнительные иконки Peerly + базовый набор `Assets`.
#[derive(Clone, Copy, Debug, Default)]
pub struct PeerlyAssets;

impl AssetSource for PeerlyAssets {
    fn load(&self, path: &str) -> GpuiResult<Option<Cow<'static, [u8]>>> {
        if let Some(bytes) = ExtraIconAssets.load(path)? {
            return Ok(Some(bytes));
        }
        Assets.load(path)
    }

    fn list(&self, path: &str) -> GpuiResult<Vec<SharedString>> {
        let mut items = ExtraIconAssets.list(path)?;
        items.extend(Assets.list(path)?);
        items.sort();
        items.dedup();
        Ok(items)
    }
}

/// Вшитые начертания моноширинного шрифта JetBrains Mono (SIL OFL 1.1).
const EMBEDDED_FONTS: &[&[u8]] = &[
    include_bytes!("../../assets/fonts/JetBrainsMono-Regular.ttf"),
    include_bytes!("../../assets/fonts/JetBrainsMono-Medium.ttf"),
    include_bytes!("../../assets/fonts/JetBrainsMono-SemiBold.ttf"),
];

/// Выбирает индекс темы/локали по имени из конфигурации (или `0` по умолчанию) и сообщает, найдено ли совпадение.
#[cfg(test)]
pub fn resolve_index_by_name<'a>(
    configured: Option<&str>,
    names: impl Iterator<Item = &'a str>,
) -> usize {
    find_index_by_name(configured, names).unwrap_or(0)
}

fn find_index_by_name<'a>(
    configured: Option<&str>,
    names: impl Iterator<Item = &'a str>,
) -> Option<usize> {
    let target = configured.map(str::trim).filter(|s| !s.is_empty())?;
    names
        .enumerate()
        .find(|(_, candidate)| candidate.eq_ignore_ascii_case(target))
        .map(|(idx, _)| idx)
}

/// Запускает главное окно приложения на текущем (основном) потоке ОС.
pub fn run(handle: AppHandle, app_dir: &Path, initial_config: Config) {
    let theme_discovery = discover_themes(&app_dir.join("themes"));
    let locale_discovery = discover_locales(&app_dir.join("locales"));
    let themes = theme_discovery.themes;
    let locales = locale_discovery.locales;

    let mut startup_notices = Vec::new();
    startup_notices.extend(theme_discovery.warnings);
    startup_notices.extend(locale_discovery.warnings);

    let configured_theme = initial_config
        .general
        .theme
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let (initial_theme_idx, theme_fallback_name) =
        match find_index_by_name(configured_theme, themes.iter().map(|t| t.name.as_str())) {
            Some(idx) => (idx, None),
            None => {
                if let Some(configured) = configured_theme {
                    tracing::warn!(
                        theme = configured,
                        "Configured theme unavailable; falling back to built-in theme"
                    );
                }
                (0, configured_theme)
            }
        };

    let configured_locale = initial_config
        .general
        .locale
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let (initial_locale_idx, locale_fallback_name) =
        match find_index_by_name(configured_locale, locales.iter().map(|l| l.name.as_str())) {
            Some(idx) => (idx, None),
            None => {
                if let Some(configured) = configured_locale {
                    tracing::warn!(
                        locale = configured,
                        "Configured locale unavailable; falling back to built-in locale"
                    );
                }
                (0, configured_locale)
            }
        };

    let app_dir_for_window = app_dir.to_path_buf();
    let initial_theme = themes
        .get(initial_theme_idx)
        .cloned()
        .unwrap_or_else(ResolvedTheme::dark_default);
    let initial_locale = locales
        .get(initial_locale_idx)
        .cloned()
        .unwrap_or_else(UiLocale::russian_default);
    if let Some(theme_name) = theme_fallback_name {
        startup_notices.push(format!(
            "{}: {theme_name}",
            initial_locale.theme_fallback_notice_prefix
        ));
    }
    if let Some(locale_name) = locale_fallback_name {
        startup_notices.push(format!(
            "{}: {locale_name}",
            initial_locale.locale_fallback_notice_prefix
        ));
    }
    let initial_title = initial_locale.app_title.clone();

    gpui_kit::application()
        .with_assets(PeerlyAssets)
        .run(move |cx| {
            // Сначала регистрируем встроенный шрифт JetBrains Mono из assets/, затем инициализируем тему и виджеты.
            let font_data: Vec<Cow<'static, [u8]>> = EMBEDDED_FONTS
                .iter()
                .map(|bytes| Cow::Borrowed(*bytes))
                .collect();
            if let Err(err) = cx.text_system().add_fonts(font_data) {
                tracing::warn!(%err, "Failed to register embedded JetBrains Mono fonts");
            }
            gpui_kit::init(cx);
            initial_theme.apply(cx);

            cx.on_window_closed(|cx, _| {
                if cx.windows().is_empty() {
                    cx.quit();
                }
            })
            .detach();

            let options = WindowOptions {
                window_bounds: Some(WindowBounds::centered(None, size(px(1080.), px(740.)), cx)),
                window_min_size: Some(size(px(880.), px(620.))),
                titlebar: Some(TitlebarOptions {
                    title: Some(initial_title),
                    ..TitleBar::title_bar_options()
                }),
                ..TitleBar::window_options()
            };

            let handle_for_window = handle.clone();
            let app_dir_for_open = app_dir_for_window.clone();
            let window_task = gpui_kit::open_window(options, cx, move |window, cx| {
                cx.new(|cx| {
                    PeerlyView::new(
                        handle_for_window,
                        app_dir_for_open,
                        themes,
                        initial_theme_idx,
                        locales,
                        initial_locale_idx,
                        startup_notices,
                        window,
                        cx,
                    )
                })
            });
            cx.spawn(async move |_| {
                if let Err(err) = window_task.await {
                    tracing::error!(%err, "Failed to open Peerly window");
                }
            })
            .detach();
        });
}

#[cfg(test)]
mod tests {
    use super::*;
    use gpui_kit::assets::IconName;

    /// Проверяет наличие всех используемых иконок UI (включая ArrowUpRight, FilePlus и Download) в `PeerlyAssets`.
    #[test]
    fn peerly_assets_provides_all_used_icons() -> Result<(), Box<dyn std::error::Error>> {
        let required_icons = [
            IconName::Menu,
            IconName::Minus,
            IconName::Close,
            IconName::Globe,
            IconName::Copy,
            IconName::ArrowUpRight,
            IconName::Check,
            IconName::Share2,
            IconName::FolderOpen,
            IconName::SendHorizontal,
            IconName::Clock,
            IconName::ContactRound,
            IconName::UserPlus,
            IconName::Delete,
            IconName::Download,
            IconName::CloudDownload,
            IconName::ChevronDown,
            IconName::FilePlus,
            IconName::Files,
            IconName::File,
            IconName::Folder,
            IconName::Info,
            IconName::RotateCcw,
            IconName::ShieldCheck,
            IconName::ShieldAlert,
            IconName::ShieldOff,
        ];
        for icon in required_icons {
            let path = icon.path();
            let loaded = PeerlyAssets.load(path.as_ref())?;
            assert!(loaded.is_some(), "missing icon asset {path}");
        }
        Ok(())
    }

    /// Проверяет подбор сохранённой темы/локали по имени с регистронезависимым сравнением.
    #[test]
    fn resolves_configured_theme_and_locale_index() {
        let names = ["Тёмная", "Светлая", "Graphite"];
        assert_eq!(
            resolve_index_by_name(Some("graphite"), names.iter().copied()),
            2
        );
        assert_eq!(
            resolve_index_by_name(Some("missing"), names.iter().copied()),
            0
        );
        assert_eq!(resolve_index_by_name(None, names.iter().copied()), 0);
    }
}
