//! Загрузка и применение тем оформления интерфейса из TOML-файлов.

use crate::errors::{App, PeerlyError};
pub use crate::gui::asset_store::APP_ASSET_VERSION;
use crate::gui::asset_store::{
    install_custom_asset_file, read_custom_toml_files, read_toml_with_size_limit,
    sanitize_custom_toml_filename,
};
use gpui_kit::component::{Theme, ThemeMode};
use gpui_kit::{App as GpuiApp, Hsla, px, rgba};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Имя встроенного моноширинного шрифта по умолчанию.
pub const EMBEDDED_MONO_FONT_FAMILY: &str = "JetBrains Mono";

/// Базовый размер шрифта интерфейса по умолчанию (px).
pub const DEFAULT_FONT_SIZE: f32 = 14.0;

const EMBEDDED_DARK_THEME_TOML: &str = include_str!("../../themes/dark.toml");
const EMBEDDED_LIGHT_THEME_TOML: &str = include_str!("../../themes/light.toml");

/// Базовый режим темы (тёмная или светлая).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ThemeKind {
    #[default]
    Dark,
    Light,
}

/// Палитра цветов темы в hex-формате (`#RRGGBB` или `#RRGGBBAA`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ThemeColorsSpec {
    /// Основной цвет фона приложения.
    pub background: String,
    /// Основной цвет текста.
    pub foreground: String,
    /// Цвет фоновых карточек и модальных окон.
    pub surface: String,
    /// Альтернативный цвет поверхности при наведении и выделении.
    pub surface_alt: String,
    /// Цвет границ панелей и разделителей.
    pub border: String,
    /// Цвет фона полей ввода.
    pub input: String,
    /// Основной акцентный цвет элементов управления.
    pub primary: String,
    /// Цвет текста поверх основного акцента.
    pub primary_foreground: String,
    /// Цвет второстепенных кнопок и подложек.
    pub secondary: String,
    /// Цвет текста на второстепенных элементах.
    pub secondary_foreground: String,
    /// Приглушённый фон внутренних блоков.
    pub muted: String,
    /// Приглушённый цвет поясняющего текста.
    pub muted_foreground: String,
    /// Акцентный цвет интерактивных подсветок.
    pub accent: String,
    /// Цвет текста на акцентной подсветке.
    pub accent_foreground: String,
    /// Цвет успешных состояний и завершения передач.
    pub success: String,
    /// Цвет предупреждений и статусов переподключения.
    pub warning: String,
    /// Цвет ошибок и деструктивных действий.
    pub danger: String,
    /// Цвет текста на фоне `danger`.
    pub danger_foreground: String,
    /// Необязательный информационный акцентный цвет (используется для иконок/бейджей сети и прогресса).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accent_info: Option<String>,
    /// Необязательный альтернативный акцентный цвет (используется для иконок пиров/файлов).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accent_alt: Option<String>,
}

impl Default for ThemeColorsSpec {
    fn default() -> Self {
        ThemeSpec::dark_default().colors
    }
}

/// Описание темы оформления в TOML-файле (строгий набор обязательных полей).
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ThemeSpec {
    /// Версия формата темы (должна совпадать с версией Peerly).
    pub version: String,
    /// Отображаемое название темы.
    pub name: String,
    /// Необязательное имя семейства шрифта (по умолчанию — встроенный `JetBrains Mono`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub font_family: Option<String>,
    /// Набор цветов палитры.
    pub colors: ThemeColorsSpec,
    /// Необязательный размер основного шрифта в пикселях (от 10 до 32).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub font_size: Option<f32>,
    /// Базовый режим (`dark` или `light`).
    pub mode: ThemeKind,
}

impl Default for ThemeSpec {
    fn default() -> Self {
        Self::dark_default()
    }
}

impl ThemeSpec {
    /// Встроенная тёмная тема по умолчанию из вшитого `themes/dark.toml`.
    pub fn dark_default() -> Self {
        match toml::from_str(EMBEDDED_DARK_THEME_TOML) {
            Ok(spec) => spec,
            Err(err) => {
                tracing::error!(%err, "Failed to parse embedded themes/dark.toml");
                Self::emergency_spec(ThemeKind::Dark)
            }
        }
    }

    /// Встроенная светлая тема из вшитого `themes/light.toml`.
    pub fn light_default() -> Self {
        match toml::from_str(EMBEDDED_LIGHT_THEME_TOML) {
            Ok(spec) => spec,
            Err(err) => {
                tracing::error!(%err, "Failed to parse embedded themes/light.toml");
                Self::emergency_spec(ThemeKind::Light)
            }
        }
    }

    fn emergency_spec(mode: ThemeKind) -> Self {
        let (name, bg, fg, surface, border, primary, primary_fg) = match mode {
            ThemeKind::Dark => (
                "Тёмная",
                "#0f1114",
                "#e5e7eb",
                "#181b1f",
                "#2a2f37",
                "#f3f4f6",
                "#111316",
            ),
            ThemeKind::Light => (
                "Светлая",
                "#f6f8fa",
                "#1f2328",
                "#ffffff",
                "#d0d7de",
                "#0969da",
                "#ffffff",
            ),
        };
        Self {
            version: APP_ASSET_VERSION.into(),
            name: name.into(),
            font_family: None,
            font_size: None,
            mode,
            colors: ThemeColorsSpec {
                background: bg.into(),
                foreground: fg.into(),
                surface: surface.into(),
                surface_alt: surface.into(),
                border: border.into(),
                input: surface.into(),
                primary: primary.into(),
                primary_foreground: primary_fg.into(),
                secondary: surface.into(),
                secondary_foreground: fg.into(),
                muted: surface.into(),
                muted_foreground: fg.into(),
                accent: surface.into(),
                accent_foreground: fg.into(),
                success: "#2ea043".into(),
                warning: "#d29922".into(),
                danger: "#da3633".into(),
                danger_foreground: "#ffffff".into(),
                accent_info: None,
                accent_alt: None,
            },
        }
    }

    /// Разбирает и строго валидирует TOML-строку темы.
    pub fn parse_str(
        content: &str,
        source_path: &Path,
    ) -> Result<(Self, ResolvedTheme), PeerlyError> {
        let spec: Self = toml::from_str(content).map_err(|source| App::InvalidTheme {
            path: source_path.to_path_buf(),
            reason: source.to_string(),
        })?;
        if spec.version.trim().is_empty() {
            return Err(App::InvalidTheme {
                path: source_path.to_path_buf(),
                reason: "missing or empty 'version' field".into(),
            }
            .into());
        }
        if spec.name.trim().is_empty() {
            return Err(App::InvalidTheme {
                path: source_path.to_path_buf(),
                reason: "missing or empty 'name' field".into(),
            }
            .into());
        }
        let resolved = spec.resolve(source_path)?;
        Ok((spec, resolved))
    }

    /// Загружает и валидирует TOML-описание темы с диска с проверкой лимита размера.
    pub fn load(path: &Path) -> Result<ResolvedTheme, PeerlyError> {
        let content = read_toml_with_size_limit(path, |p, reason| {
            App::InvalidTheme { path: p, reason }.into()
        })?;

        let (_, resolved) = Self::parse_str(&content, path)?;
        Ok(resolved)
    }

    /// Преобразует строковые hex-цвета в готовые цвета GPUI с проверкой формата.
    pub fn resolve(&self, source_path: &Path) -> Result<ResolvedTheme, PeerlyError> {
        if let Some(family) = &self.font_family {
            if family.trim().is_empty() {
                return Err(App::InvalidTheme {
                    path: source_path.to_path_buf(),
                    reason: "font_family must not be empty".into(),
                }
                .into());
            }
            if !family
                .trim()
                .eq_ignore_ascii_case(EMBEDDED_MONO_FONT_FAMILY)
            {
                tracing::warn!(
                    path = %source_path.display(),
                    requested_font = %family,
                    "Custom theme font_family is ignored; Peerly enforces embedded JetBrains Mono"
                );
            }
        }
        // Весь интерфейс Peerly использует только вшитый шрифт JetBrains Mono из assets/.
        let font_family = EMBEDDED_MONO_FONT_FAMILY.to_string();

        let font_size = match self.font_size {
            Some(size) if !size.is_finite() || !(10.0..=32.0).contains(&size) => {
                return Err(App::InvalidTheme {
                    path: source_path.to_path_buf(),
                    reason: format!("font_size must be between 10.0 and 32.0 (got {size})"),
                }
                .into());
            }
            Some(size) => size,
            None => DEFAULT_FONT_SIZE,
        };

        let c = &self.colors;
        Ok(ResolvedTheme {
            name: self.name.clone(),
            mode: self.mode,
            font_family,
            font_size,
            background: parse_hex_color(&c.background, "background", source_path)?,
            foreground: parse_hex_color(&c.foreground, "foreground", source_path)?,
            surface: parse_hex_color(&c.surface, "surface", source_path)?,
            surface_alt: parse_hex_color(&c.surface_alt, "surface_alt", source_path)?,
            border: parse_hex_color(&c.border, "border", source_path)?,
            input: parse_hex_color(&c.input, "input", source_path)?,
            primary: parse_hex_color(&c.primary, "primary", source_path)?,
            primary_foreground: parse_hex_color(
                &c.primary_foreground,
                "primary_foreground",
                source_path,
            )?,
            secondary: parse_hex_color(&c.secondary, "secondary", source_path)?,
            secondary_foreground: parse_hex_color(
                &c.secondary_foreground,
                "secondary_foreground",
                source_path,
            )?,
            muted: parse_hex_color(&c.muted, "muted", source_path)?,
            muted_foreground: parse_hex_color(
                &c.muted_foreground,
                "muted_foreground",
                source_path,
            )?,
            accent: parse_hex_color(&c.accent, "accent", source_path)?,
            accent_foreground: parse_hex_color(
                &c.accent_foreground,
                "accent_foreground",
                source_path,
            )?,
            success: parse_hex_color(&c.success, "success", source_path)?,
            warning: parse_hex_color(&c.warning, "warning", source_path)?,
            danger: parse_hex_color(&c.danger, "danger", source_path)?,
            danger_foreground: parse_hex_color(
                &c.danger_foreground,
                "danger_foreground",
                source_path,
            )?,
            accent_info: match &c.accent_info {
                Some(raw) => parse_hex_color(raw, "accent_info", source_path)?,
                None => default_accent_info(self.mode),
            },
            accent_alt: match &c.accent_alt {
                Some(raw) => parse_hex_color(raw, "accent_alt", source_path)?,
                None => default_accent_alt(self.mode),
            },
        })
    }
}

fn default_accent_info(mode: ThemeKind) -> Hsla {
    match mode {
        ThemeKind::Dark => rgba(0x3b82f6ff).into(),
        ThemeKind::Light => rgba(0x0969daff).into(),
    }
}

fn default_accent_alt(mode: ThemeKind) -> Hsla {
    match mode {
        ThemeKind::Dark => rgba(0x06b6d4ff).into(),
        ThemeKind::Light => rgba(0x0891b2ff).into(),
    }
}

/// Провалидированная тема с готовыми `Hsla`-цветами для рендера в GPUI.
#[derive(Debug, Clone)]
pub struct ResolvedTheme {
    /// Отображаемое имя темы.
    pub name: String,
    /// Используемое семейство моноширинного шрифта.
    pub font_family: String,
    /// Основной цвет фона приложения.
    pub background: Hsla,
    /// Основной цвет текста.
    pub foreground: Hsla,
    /// Цвет фоновых карточек и всплывающих панелей.
    pub surface: Hsla,
    /// Альтернативный цвет поверхности при наведении и выборе.
    pub surface_alt: Hsla,
    /// Цвет рамок и разделителей.
    pub border: Hsla,
    /// Цвет фона полей ввода.
    pub input: Hsla,
    /// Основной акцентный цвет.
    pub primary: Hsla,
    /// Цвет текста поверх основного акцента.
    pub primary_foreground: Hsla,
    /// Цвет второстепенных элементов.
    pub secondary: Hsla,
    /// Цвет текста на второстепенных элементах.
    pub secondary_foreground: Hsla,
    /// Приглушённый цвет внутренних блоков.
    pub muted: Hsla,
    /// Приглушённый цвет вторичного текста.
    pub muted_foreground: Hsla,
    /// Акцентный цвет интерактивных элементов.
    pub accent: Hsla,
    /// Цвет текста на акцентной подсветке.
    pub accent_foreground: Hsla,
    /// Цвет успешного статуса.
    pub success: Hsla,
    /// Цвет предупреждения.
    pub warning: Hsla,
    /// Цвет ошибки.
    pub danger: Hsla,
    /// Цвет текста поверх `danger`.
    pub danger_foreground: Hsla,
    /// Информационный акцентный цвет (`theme.colors.blue`).
    pub accent_info: Hsla,
    /// Альтернативный акцентный цвет (`theme.colors.cyan`).
    pub accent_alt: Hsla,
    /// Базовый размер основного шрифта в пикселях.
    pub font_size: f32,
    /// Тёмный или светлый режим палитры.
    pub mode: ThemeKind,
}

impl ResolvedTheme {
    /// Возвращает встроенную тёмную тему по умолчанию.
    pub fn dark_default() -> Self {
        let spec = ThemeSpec::dark_default();
        // Дефолтная палитра содержит только валидные литеральные hex-цвета.
        match spec.resolve(Path::new("builtin-dark")) {
            Ok(theme) => theme,
            Err(_) => Self::fallback_hsla(ThemeKind::Dark),
        }
    }

    /// Возвращает встроенную светлую тему.
    pub fn light_default() -> Self {
        let spec = ThemeSpec::light_default();
        match spec.resolve(Path::new("builtin-light")) {
            Ok(theme) => theme,
            Err(_) => Self::fallback_hsla(ThemeKind::Light),
        }
    }

    fn fallback_hsla(mode: ThemeKind) -> Self {
        let (bg, fg, surface, border, primary, primary_fg) = match mode {
            ThemeKind::Dark => (
                rgba(0x0f1114ff).into(),
                rgba(0xe5e7ebff).into(),
                rgba(0x181b1fff).into(),
                rgba(0x2a2f37ff).into(),
                rgba(0xf3f4f6ff).into(),
                rgba(0x111316ff).into(),
            ),
            ThemeKind::Light => (
                rgba(0xf6f8faff).into(),
                rgba(0x1f2328ff).into(),
                rgba(0xffffffff).into(),
                rgba(0xd0d7deff).into(),
                rgba(0x0969daff).into(),
                rgba(0xffffffff).into(),
            ),
        };
        Self {
            name: "Fallback".into(),
            mode,
            font_family: EMBEDDED_MONO_FONT_FAMILY.into(),
            font_size: DEFAULT_FONT_SIZE,
            background: bg,
            foreground: fg,
            surface,
            surface_alt: surface,
            border,
            input: surface,
            primary,
            primary_foreground: primary_fg,
            secondary: surface,
            secondary_foreground: fg,
            muted: surface,
            muted_foreground: fg,
            accent: surface,
            accent_foreground: fg,
            success: rgba(0x2ea043ff).into(),
            warning: rgba(0xd29922ff).into(),
            danger: rgba(0xda3633ff).into(),
            danger_foreground: rgba(0xffffffff).into(),
            accent_info: default_accent_info(mode),
            accent_alt: default_accent_alt(mode),
        }
    }

    /// Применяет тему к глобальному `Theme` из `gpui-component` и обновляет окна.
    pub fn apply(&self, cx: &mut GpuiApp) {
        let gpui_mode = match self.mode {
            ThemeKind::Dark => ThemeMode::Dark,
            ThemeKind::Light => ThemeMode::Light,
        };
        Theme::change(gpui_mode, None, cx);

        // Весь интерфейс Peerly использует только вшитый шрифт JetBrains Mono из assets/.
        let chosen_font = self.font_family.clone();
        let installed = cx.text_system().all_font_names();
        if !installed.iter().any(|name| name == &chosen_font) {
            tracing::warn!(
                font = %chosen_font,
                "Embedded JetBrains Mono not found in text system list; applying name directly"
            );
        }

        let colors = self.clone();
        let (primary_hover, primary_active) = derive_primary_states(colors.primary, colors.mode);
        Theme::update(cx, move |theme| {
            theme.font_family = chosen_font.clone().into();
            theme.mono_font_family = chosen_font.into();
            theme.font_size = px(colors.font_size);
            theme.mono_font_size = px((colors.font_size - 1.0).max(10.0));
            theme.background = colors.background;
            theme.foreground = colors.foreground;
            theme.popover = colors.surface;
            theme.popover_foreground = colors.foreground;
            theme.group_box = colors.surface;
            theme.group_box_foreground = colors.foreground;
            theme.colors.list = colors.surface;
            theme.colors.list_hover = colors.surface_alt;
            theme.colors.list_active = colors.surface_alt;
            theme.colors.list_active_border = colors.border;
            theme.border = colors.border;
            theme.input = colors.input;
            theme.ring = colors.primary;
            theme.primary = colors.primary;
            theme.primary_foreground = colors.primary_foreground;
            theme.primary_hover = primary_hover;
            theme.primary_active = primary_active;
            theme.secondary = colors.secondary;
            theme.secondary_foreground = colors.secondary_foreground;
            theme.secondary_hover = colors.surface_alt;
            theme.secondary_active = colors.accent;
            theme.muted = colors.muted;
            theme.muted_foreground = colors.muted_foreground;
            theme.accent = colors.accent;
            theme.accent_foreground = colors.accent_foreground;
            theme.success = colors.success;
            theme.warning = colors.warning;
            theme.danger = colors.danger;
            theme.danger_foreground = colors.danger_foreground;
            theme.colors.blue = colors.accent_info;
            theme.colors.cyan = colors.accent_alt;
            theme.progress_bar = colors.primary;

            theme.tokens.background = colors.background.into();
            theme.tokens.popover = colors.surface.into();
            theme.tokens.primary = colors.primary.into();
            theme.tokens.secondary = colors.secondary.into();
            theme.tokens.muted = colors.muted.into();
            theme.tokens.accent = colors.accent.into();
            theme.tokens.danger = colors.danger.into();
        });
    }
}

/// Результат сканирования каталога пользовательских тем вместе с предупреждениями об ошибках.
#[derive(Debug, Clone)]
pub struct ThemeDiscovery {
    /// Список встроенных и успешно загруженных пользовательских тем.
    pub themes: Vec<ResolvedTheme>,
    /// Диагностические предупреждения для пропущенных повреждённых файлов.
    pub warnings: Vec<String>,
}

/// Подготовленный к импорту пользовательский файл темы после строгой валидации.
#[derive(Debug, Clone)]
pub struct PreparedCustomTheme {
    /// Версия формата темы из TOML.
    pub version: String,
    /// Исходное содержимое валидного TOML-файла для копирования в каталог приложения.
    pub raw_toml: String,
    /// Безопасное имя файла внутри `<app_dir>/themes`.
    pub file_name: String,
}

/// Читает и строго валидирует выбранный пользователем `.toml` темы до копирования.
pub fn prepare_custom_theme_import(source_path: &Path) -> Result<PreparedCustomTheme, PeerlyError> {
    let raw_toml = read_toml_with_size_limit(source_path, |p, reason| {
        App::InvalidTheme { path: p, reason }.into()
    })?;
    let (spec, _) = ThemeSpec::parse_str(&raw_toml, source_path)?;
    let file_name =
        sanitize_custom_toml_filename(source_path, &["dark.toml", "light.toml"], "custom-theme");

    Ok(PreparedCustomTheme {
        version: spec.version,
        raw_toml,
        file_name,
    })
}

/// Копирует проверенный файл темы в каталог приложения и загружает тему уже из него.
pub fn install_custom_theme(
    prepared: &PreparedCustomTheme,
    themes_dir: &Path,
) -> Result<(PathBuf, ResolvedTheme), PeerlyError> {
    let dest_path = install_custom_asset_file(
        &prepared.raw_toml,
        &prepared.file_name,
        themes_dir,
        |p, r| App::InvalidTheme { path: p, reason: r }.into(),
    )?;
    let resolved = ThemeSpec::load(&dest_path)?;
    Ok((dest_path, resolved))
}

/// Сканирует каталог `<app_dir>/themes` на наличие валидных `.toml` тем.
pub fn discover_themes(themes_dir: &Path) -> ThemeDiscovery {
    let mut themes = vec![
        ResolvedTheme::dark_default(),
        ResolvedTheme::light_default(),
    ];
    let mut warnings = Vec::new();

    for path in read_custom_toml_files(themes_dir, &mut warnings, "themes") {
        match ThemeSpec::load(&path) {
            Ok(theme) => themes.push(theme),
            Err(err) => {
                tracing::warn!(%err, path = %path.display(), "Skipping invalid theme TOML");
                let file_label = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("theme.toml");
                warnings.push(format!("{file_label}: {err}"));
            }
        }
    }

    ThemeDiscovery { themes, warnings }
}

fn derive_primary_states(primary: Hsla, mode: ThemeKind) -> (Hsla, Hsla) {
    let (hover_delta, active_delta) = match mode {
        ThemeKind::Dark => (-0.08_f32, -0.16_f32),
        ThemeKind::Light => (-0.06_f32, -0.12_f32),
    };
    (
        Hsla {
            l: (primary.l + hover_delta).clamp(0.05, 0.95),
            ..primary
        },
        Hsla {
            l: (primary.l + active_delta).clamp(0.05, 0.95),
            ..primary
        },
    )
}

fn parse_hex_color(value: &str, field: &str, path: &Path) -> Result<Hsla, PeerlyError> {
    let hex = value.trim().strip_prefix('#').ok_or_else(|| {
        PeerlyError::from(App::InvalidTheme {
            path: path.to_path_buf(),
            reason: format!("field '{field}' must start with '#' (got {value:?})"),
        })
    })?;

    let packed: u32 = match hex.len() {
        6 => {
            let rgb = u32::from_str_radix(hex, 16).map_err(|err| App::InvalidTheme {
                path: path.to_path_buf(),
                reason: format!("invalid hex in '{field}': {err}"),
            })?;
            (rgb << 8) | 0xFF
        }
        8 => u32::from_str_radix(hex, 16).map_err(|err| App::InvalidTheme {
            path: path.to_path_buf(),
            reason: format!("invalid hex in '{field}': {err}"),
        })?,
        _ => {
            return Err(App::InvalidTheme {
                path: path.to_path_buf(),
                reason: format!("field '{field}' must be #RRGGBB or #RRGGBBAA"),
            }
            .into());
        }
    };

    Ok(rgba(packed).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestDir;
    use std::fs;

    /// Проверяет валидность обоих вшитых `.toml`-файлов тем и совпадение их версии.
    #[test]
    fn embedded_themes_parse_cleanly_and_match_version() -> Result<(), Box<dyn std::error::Error>> {
        let (dark_spec, dark_resolved) =
            ThemeSpec::parse_str(EMBEDDED_DARK_THEME_TOML, Path::new("themes/dark.toml"))?;
        assert_eq!(dark_spec.version, APP_ASSET_VERSION);
        assert_eq!(dark_resolved.mode, ThemeKind::Dark);

        let (light_spec, light_resolved) =
            ThemeSpec::parse_str(EMBEDDED_LIGHT_THEME_TOML, Path::new("themes/light.toml"))?;
        assert_eq!(light_spec.version, APP_ASSET_VERSION);
        assert_eq!(light_resolved.mode, ThemeKind::Light);
        Ok(())
    }

    /// Проверяет загрузку полной кастомной темы из TOML и импорт в каталог приложения.
    #[test]
    fn loads_and_installs_custom_theme_from_toml() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let source_path = dir.path.join("nord.toml");
        let themes_dir = dir.path.join("app_themes");

        let custom_toml = EMBEDDED_DARK_THEME_TOML
            .replacen("name = \"Тёмная\"", "name = \"Nord Custom\"", 1)
            .replacen("#0f1114", "#2e3440", 1)
            .replacen("#f3f4f6", "#88c0d0cc", 1);
        let custom_toml = format!(
            "font_family = \"Cascadia Mono\"\nfont_size = 15.0\n{}",
            custom_toml
        );
        fs::write(&source_path, custom_toml)?;

        let prepared = prepare_custom_theme_import(&source_path)?;
        assert_eq!(prepared.version, APP_ASSET_VERSION);
        let (installed_path, theme) = install_custom_theme(&prepared, &themes_dir)?;
        // Удаление исходного файла пользователя не ломает загруженную копию.
        fs::remove_file(&source_path)?;
        assert!(installed_path.exists());
        assert_eq!(theme.name, "Nord Custom");
        assert_eq!(theme.mode, ThemeKind::Dark);
        assert_eq!(theme.font_family, EMBEDDED_MONO_FONT_FAMILY);
        assert_eq!(theme.font_size, 15.0);

        let reloaded = ThemeSpec::load(&installed_path)?;
        assert_eq!(reloaded.name, "Nord Custom");
        Ok(())
    }

    /// Проверяет отказ при нехватке обязательных полей, некорректном hex-цвете, размере шрифта или неизвестном поле.
    #[test]
    fn rejects_incomplete_invalid_hex_and_unknown_fields() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = TestDir::new()?;
        let incomplete = dir.path.join("incomplete.toml");
        fs::write(
            &incomplete,
            "version = \"1.0.0\"\nname = \"Partial\"\nmode = \"dark\"\n",
        )?;
        assert!(matches!(
            ThemeSpec::load(&incomplete),
            Err(PeerlyError::App(App::InvalidTheme { .. }))
        ));

        let bad_hex = dir.path.join("bad_hex.toml");
        fs::write(
            &bad_hex,
            EMBEDDED_DARK_THEME_TOML.replacen("#0f1114", "not-hex", 1),
        )?;
        assert!(matches!(
            ThemeSpec::load(&bad_hex),
            Err(PeerlyError::App(App::InvalidTheme { .. }))
        ));

        let bad_size = dir.path.join("bad_size.toml");
        fs::write(
            &bad_size,
            format!("font_size = 64.0\n{EMBEDDED_DARK_THEME_TOML}"),
        )?;
        assert!(matches!(
            ThemeSpec::load(&bad_size),
            Err(PeerlyError::App(App::InvalidTheme { .. }))
        ));

        let unknown_field = dir.path.join("unknown.toml");
        fs::write(
            &unknown_field,
            format!("unknown_key = 123\n{EMBEDDED_DARK_THEME_TOML}"),
        )?;
        assert!(matches!(
            ThemeSpec::load(&unknown_field),
            Err(PeerlyError::App(App::InvalidTheme { .. }))
        ));
        Ok(())
    }

    /// Проверяет поиск кастомных тем в каталоге и формирование предупреждений для битых файлов.
    #[test]
    fn discovers_valid_themes_and_reports_broken() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        fs::write(
            dir.path.join("custom.toml"),
            EMBEDDED_DARK_THEME_TOML.replacen("name = \"Тёмная\"", "name = \"Custom\"", 1),
        )?;
        fs::write(dir.path.join("broken.toml"), "not = [valid")?;
        fs::write(
            dir.path.join("missing_fields.toml"),
            "name = \"OnlyName\"\n",
        )?;

        let discovery = discover_themes(&dir.path);
        assert_eq!(discovery.themes.len(), 3);
        assert!(discovery.themes.iter().any(|t| t.name == "Custom"));
        assert_eq!(discovery.warnings.len(), 2);
        Ok(())
    }

    /// Проверяет генерацию уникального имени при совпадении файла темы (без молчаливой перезаписи).
    #[test]
    fn unique_toml_dest_path_avoids_overwriting_existing_theme()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let custom_src = dir.path.join("mytheme.toml");
        let themes_dir = dir.path.join("themes");
        fs::write(&custom_src, EMBEDDED_DARK_THEME_TOML)?;

        let prepared = prepare_custom_theme_import(&custom_src)?;
        let (first_path, _) = install_custom_theme(&prepared, &themes_dir)?;
        let (second_path, _) = install_custom_theme(&prepared, &themes_dir)?;
        assert_ne!(first_path, second_path);
        assert!(first_path.exists());
        assert!(second_path.exists());
        Ok(())
    }
}
