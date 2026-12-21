//! Загрузка и структура локализации интерфейса из TOML-файлов (русский язык по умолчанию).

use crate::errors::{App, PeerlyError};
use crate::gui::asset_store::{
    APP_ASSET_VERSION, install_custom_asset_file, read_custom_toml_files,
    read_toml_with_size_limit, sanitize_custom_toml_filename,
};
use gpui_kit::SharedString;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

const EMBEDDED_RU_LOCALE_TOML: &str = include_str!("../../locales/ru.toml");
const EMBEDDED_EN_LOCALE_TOML: &str = include_str!("../../locales/en.toml");

/// Полная схема локализации интерфейса (все поля обязательны при загрузке из TOML).
/// Поля хранятся в `SharedString` для `O(1)` клонирования в `render()`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UiLocale {
    /// Версия формата перевода (должна совпадать с версией Peerly).
    pub version: SharedString,
    /// Отображаемое название языка.
    pub name: SharedString,
    /// Заголовок главного окна приложения.
    pub app_title: SharedString,
    /// Метка списка локальных адресов прослушивания.
    pub listen_addresses_label: SharedString,
    /// Текст при отсутствии активных адресов прослушивания.
    pub no_listen_addresses: SharedString,
    /// Короткая метка публичного внешнего адреса узла.
    pub address_public_badge: SharedString,
    /// Короткая метка локального адреса прослушивания.
    pub address_local_badge: SharedString,
    /// Предупреждение, когда UDP-зонд зафиксировал переназначение порта NAT.
    pub nat_port_rewriting_warning: SharedString,
    /// Предупреждение при обнаружении активного TUN VPN-интерфейса (`198.18.0.0/15`).
    pub tun_vpn_warning: SharedString,
    /// Всплывающее уведомление после копирования в буфер обмена.
    pub copied_notice: SharedString,
    /// Подсказка в поле ввода кода или прямого адреса.
    pub connect_placeholder: SharedString,
    /// Текст кнопки подключения к пиру.
    pub connect_button: SharedString,
    /// Подпись настройки выбора темы.
    pub theme_button: SharedString,
    /// Подпись настройки выбора языка.
    pub locale_button: SharedString,
    /// Заголовок левой панели со списком пиров.
    pub peers_heading: SharedString,
    /// Сообщение при отсутствии обнаруженных или подключённых пиров.
    pub peers_empty: SharedString,
    /// Статус подключённого пира.
    pub peer_connected_label: SharedString,
    /// Статус обнаруженного пира.
    pub peer_discovered_label: SharedString,
    /// Кнопка выбора отправляемых файлов или папок.
    pub choose_file_button: SharedString,
    /// Пункт меню выбора отдельных файлов.
    pub choose_files_option: SharedString,
    /// Пункт меню выбора папки.
    pub choose_folder_option: SharedString,
    /// Подсказка сброса выбранных элементов отправки.
    pub clear_selection_button: SharedString,
    /// Подсказка области drag-and-drop.
    pub drop_hint: SharedString,
    /// Текст карточки отправки, когда элементы не выбраны.
    pub no_file_selected: SharedString,
    /// Кнопка отправки предложения выбранному пиру.
    pub send_file_button: SharedString,
    /// Заголовок модального окна входящего предложения.
    pub incoming_heading: SharedString,
    /// Подпись отправителя во входящем предложении и отчёте.
    pub sender_label: SharedString,
    /// Подпись общего размера.
    pub size_label: SharedString,
    /// Подпись каталога сохранения.
    pub destination_dir_label: SharedString,
    /// Текст выбора папки по умолчанию.
    pub choose_folder_button: SharedString,
    /// Кнопка смены папки сохранения входящего предложения.
    pub change_folder_button: SharedString,
    /// Кнопка открытия дерева файлов входящего предложения.
    pub offer_files_button: SharedString,
    /// Заголовок дерева файлов входящего предложения.
    pub offer_files_heading: SharedString,
    /// Метка количества файлов.
    pub offer_files_count_label: SharedString,
    /// Метка количества папок.
    pub offer_folders_count_label: SharedString,
    /// Метка суммарного размера пакета.
    pub offer_total_size_label: SharedString,
    /// Кнопка принятия входящего предложения.
    pub accept_button: SharedString,
    /// Кнопка отклонения входящего предложения.
    pub reject_button: SharedString,
    /// Причина отказа по умолчанию, передаваемая отправителю.
    pub reject_reason_default: SharedString,
    /// Метка исходящей передачи в истории.
    pub direction_outgoing: SharedString,
    /// Метка входящей передачи в истории.
    pub direction_incoming: SharedString,
    /// Префикс заголовка предложенной передачи.
    pub transfer_offered_prefix: SharedString,
    /// Префикс заголовка активной отправки.
    pub transfer_sending_prefix: SharedString,
    /// Префикс заголовка активного приёма.
    pub transfer_receiving_prefix: SharedString,
    /// Префикс заголовка завершённой отправки.
    pub transfer_sent_prefix: SharedString,
    /// Префикс заголовка завершённого приёма.
    pub transfer_received_prefix: SharedString,
    /// Слово «файлов» после счётчика.
    pub transfer_files_word: SharedString,
    /// Префикс статуса проверки целостности.
    pub transfer_verifying_prefix: SharedString,
    /// Итоговая строка при успешной отправке всех файлов.
    pub transfer_all_sent: SharedString,
    /// Итоговая строка при успешном получении всех файлов.
    pub transfer_all_received: SharedString,
    /// Метка количества пропущенных уже готовых файлов при докачке.
    pub transfer_skipped_label: SharedString,
    /// Метка количества докачанных файлов при возобновлении.
    pub transfer_resumed_label: SharedString,
    /// Кнопка открытия окна отчёта по принятым файлам.
    pub transfer_report_button: SharedString,
    /// Заголовок модального окна отчёта о передаче.
    pub transfer_report_heading: SharedString,
    /// Подпись каталога сохранения в отчёте.
    pub transfer_report_saved_to_label: SharedString,
    /// Кнопка открытия папки назначения из отчёта.
    pub transfer_report_open_folder_button: SharedString,
    /// Метка хэша BLAKE3 в строке отчёта.
    pub transfer_report_hash_label: SharedString,
    /// Кнопка отмены текущей операции или закрытия диалога подтверждения.
    pub cancel_button: SharedString,
    /// Кнопка скрытия карточки завершённой или ошибочной передачи.
    pub dismiss_button: SharedString,
    /// Текст этапа подготовки хэшей источника.
    pub stage_preparing: SharedString,
    /// Текст этапа ожидания ответа получателя.
    pub stage_waiting_decision: SharedString,
    /// Текст этапа ожидания восстановления связи.
    pub stage_reconnecting: SharedString,
    /// Текст статуса отменённой передачи.
    pub stage_cancelled: SharedString,
    /// Префикс сообщения об ошибке передачи.
    pub stage_failed_prefix: SharedString,
    /// Уведомление о некорректном коде или адресе пира.
    pub invalid_address_notice: SharedString,
    /// Пункт меню открытия настроек.
    pub settings_button: SharedString,
    /// Заголовок окна настроек.
    pub settings_heading: SharedString,
    /// Заголовок секции «Главное» в настройках.
    pub settings_section_general: SharedString,
    /// Заголовок секции «Сеть» в настройках.
    pub settings_section_network: SharedString,
    /// Заголовок секции «Внешний вид» в настройках.
    pub settings_section_appearance: SharedString,
    /// Подпись пути сохранения по умолчанию.
    pub settings_download_dir_label: SharedString,
    /// Текст-заглушка при использовании системной папки загрузок.
    pub settings_download_dir_placeholder: SharedString,
    /// Подпись выбора каталога данных приложения.
    pub settings_storage_mode_label: SharedString,
    /// Вариант «Система» для каталога данных.
    pub settings_storage_system: SharedString,
    /// Вариант «Приложение» для каталога данных.
    pub settings_storage_current: SharedString,
    /// Подпись локального адреса прослушивания.
    pub settings_listen_addr_label: SharedString,
    /// Placeholder адреса прослушивания.
    pub settings_listen_addr_placeholder: SharedString,
    /// Подпись лимита истории передач.
    pub settings_history_limit_label: SharedString,
    /// Placeholder поля лимита истории.
    pub settings_history_limit_placeholder: SharedString,
    /// Подпись размера чанка передачи.
    pub settings_chunk_size_label: SharedString,
    /// Всплывающая подсказка о месте хранения данных приложения.
    pub settings_storage_mode_hint: SharedString,
    /// Всплывающая подсказка о лимите истории.
    pub settings_history_limit_hint: SharedString,
    /// Всплывающая подсказка об адресе прослушивания.
    pub settings_listen_addr_hint: SharedString,
    /// Всплывающая подсказка о сервере signaling.
    pub settings_signaling_url_hint: SharedString,
    /// Всплывающая подсказка о политике `wss://` / `ws://`.
    pub settings_ws_encryption_hint: SharedString,
    /// Всплывающая подсказка о выборе размера чанка.
    pub settings_chunk_size_hint: SharedString,
    /// Подсказка кнопки импорта файла темы.
    pub settings_import_theme_tooltip: SharedString,
    /// Подсказка кнопки импорта файла перевода.
    pub settings_import_locale_tooltip: SharedString,
    /// Подсказка кнопки открытия папки тем.
    pub settings_open_themes_tooltip: SharedString,
    /// Подсказка кнопки открытия папки переводов.
    pub settings_open_locales_tooltip: SharedString,
    /// Заголовок модального окна несовпадения версии ресурса.
    pub asset_version_mismatch_heading: SharedString,
    /// Пояснительный текст о рисках применения файла другой версии.
    pub asset_version_mismatch_body: SharedString,
    /// Метка версии файла в диалоге подтверждения.
    pub asset_version_file_label: SharedString,
    /// Метка текущей версии приложения в диалоге подтверждения.
    pub asset_version_app_label: SharedString,
    /// Кнопка принудительного применения темы/перевода другой версии.
    pub asset_apply_anyway_button: SharedString,
    /// Префикс ошибки импорта пользовательского ресурса.
    pub asset_import_failed_prefix: SharedString,
    /// Уведомление об успешном импорте темы или перевода.
    pub asset_imported_notice: SharedString,
    /// Префикс уведомления при откате на встроенную тему.
    pub theme_fallback_notice_prefix: SharedString,
    /// Префикс уведомления при откате на встроенный язык.
    pub locale_fallback_notice_prefix: SharedString,
    /// Кнопка сохранения настроек.
    pub settings_save_button: SharedString,
    /// Уведомление после сохранения настроек.
    pub settings_saved_notice: SharedString,
    /// Статус отключённого signaling-клиента.
    pub signaling_disabled: SharedString,
    /// Статус процесса подключения к signaling.
    pub signaling_connecting: SharedString,
    /// Статус недоступности signaling-сервера.
    pub signaling_unavailable: SharedString,
    /// Префикс подключённого signaling-узла.
    pub signaling_connected_prefix: SharedString,
    /// Резервное имя хоста signaling, если URL не содержит домена.
    pub signaling_host_fallback: SharedString,
    /// Placeholder кнопки с временным кодом signaling.
    pub signaling_code_placeholder: SharedString,
    /// Название источника пира mDNS.
    pub peer_source_mdns: SharedString,
    /// Название источника пира Signaling.
    pub peer_source_signaling: SharedString,
    /// Название источника прямого подключения.
    pub peer_source_direct: SharedString,
    /// Пункт меню истории передач.
    pub history_button: SharedString,
    /// Пункт меню адресной книги контактов.
    pub contacts_button: SharedString,
    /// Заголовок модального окна истории.
    pub history_heading: SharedString,
    /// Текст при пустом журнале истории.
    pub history_empty: SharedString,
    /// Кнопка полной очистки истории.
    pub history_clear_button: SharedString,
    /// Статус завершённой записи истории.
    pub history_status_completed: SharedString,
    /// Статус отменённой записи истории.
    pub history_status_cancelled: SharedString,
    /// Статус ошибочной записи истории.
    pub history_status_failed: SharedString,
    /// Метка длительности передачи.
    pub history_duration_label: SharedString,
    /// Метка средней скорости передачи.
    pub history_speed_label: SharedString,
    /// Заголовок модального окна контактов.
    pub contacts_heading: SharedString,
    /// Текст при пустой адресной книге.
    pub contacts_empty: SharedString,
    /// Placeholder имени нового контакта.
    pub contact_name_placeholder: SharedString,
    /// Placeholder PeerId или Multiaddr нового контакта.
    pub contact_target_placeholder: SharedString,
    /// Кнопка добавления контакта.
    pub contact_add_button: SharedString,
    /// Кнопка заполнения полей из выбранного пира.
    pub contact_fill_selected_button: SharedString,
    /// Кнопка подключения к офлайн-контакту.
    pub contact_connect_button: SharedString,
    /// Кнопка выбора онлайн-контакта для отправки.
    pub contact_select_button: SharedString,
    /// Уведомление об отсутствии сохранённого адреса у контакта.
    pub contact_no_address_notice: SharedString,
    /// Уведомление о запуске подключения к контакту.
    pub contact_connecting_notice: SharedString,
    /// Уведомление об успешном добавлении контакта.
    pub contact_saved_notice: SharedString,
    /// Статус контакта не в сети.
    pub contact_offline_label: SharedString,
    /// Ошибка при некорректном `PeerId` в записи контакта.
    pub contact_invalid_peer_id_notice: SharedString,
    /// Подпись URL сервера signaling в настройках.
    pub settings_signaling_url_label: SharedString,
    /// Placeholder поля URL signaling.
    pub settings_signaling_url_placeholder: SharedString,
    /// Подпись режима шифрования WebSocket.
    pub settings_allow_insecure_ws_label: SharedString,
    /// Надпись режима без обязательного TLS (`ws://` разрешён).
    pub settings_allow_insecure_enabled: SharedString,
    /// Надпись режима строгого TLS (`wss://`).
    pub settings_allow_insecure_disabled: SharedString,
    /// Единица измерения: байты.
    pub unit_bytes: SharedString,
    /// Единица измерения: кибибайты.
    pub unit_kib: SharedString,
    /// Единица измерения: мебибайты.
    pub unit_mib: SharedString,
    /// Единица измерения: гибибайты.
    pub unit_gib: SharedString,
    /// Единица времени: миллисекунды.
    pub unit_ms: SharedString,
    /// Единица времени: секунды.
    pub unit_sec: SharedString,
    /// Единица времени: минуты.
    pub unit_min: SharedString,
    /// Единица времени: часы.
    pub unit_hour: SharedString,
    /// Суффикс скорости (в секунду).
    pub unit_per_sec_suffix: SharedString,
}

impl Default for UiLocale {
    fn default() -> Self {
        Self::russian_default()
    }
}

impl UiLocale {
    /// Встроенная русская локализация из вшитого `locales/ru.toml`.
    pub fn russian_default() -> Self {
        match Self::parse_str(EMBEDDED_RU_LOCALE_TOML, Path::new("locales/ru.toml")) {
            Ok(locale) => locale,
            Err(err) => {
                tracing::error!(%err, "Failed to parse embedded locales/ru.toml");
                Self::emergency_fallback("Русский", true)
            }
        }
    }

    /// Встроенная английская локализация из вшитого `locales/en.toml`.
    pub fn english_default() -> Self {
        match Self::parse_str(EMBEDDED_EN_LOCALE_TOML, Path::new("locales/en.toml")) {
            Ok(locale) => locale,
            Err(err) => {
                tracing::error!(%err, "Failed to parse embedded locales/en.toml");
                Self::emergency_fallback("English", false)
            }
        }
    }

    fn emergency_fallback(name: &str, russian: bool) -> Self {
        Self {
            version: APP_ASSET_VERSION.into(),
            name: name.into(),
            app_title: "Peerly".into(),
            listen_addresses_label: if russian {
                "Ваши адреса"
            } else {
                "Your addresses"
            }
            .into(),
            no_listen_addresses: if russian {
                "Ожидание..."
            } else {
                "Waiting..."
            }
            .into(),
            address_public_badge: if russian {
                "Публичный"
            } else {
                "Public"
            }
            .into(),
            address_local_badge: if russian {
                "Локальный"
            } else {
                "Local"
            }
            .into(),
            nat_port_rewriting_warning: if russian {
                "NAT меняет внешний порт"
            } else {
                "NAT rewrites port"
            }
            .into(),
            tun_vpn_warning: if russian {
                "Обнаружен TUN VPN"
            } else {
                "TUN VPN detected"
            }
            .into(),
            copied_notice: "OK".into(),
            connect_placeholder: "...".into(),
            connect_button: if russian {
                "Подключиться"
            } else {
                "Connect"
            }
            .into(),
            theme_button: if russian { "Тема" } else { "Theme" }.into(),
            locale_button: if russian { "Язык" } else { "Language" }.into(),
            peers_heading: if russian { "Пиры" } else { "Peers" }.into(),
            peers_empty: SharedString::default(),
            peer_connected_label: if russian {
                "Подключён"
            } else {
                "Connected"
            }
            .into(),
            peer_discovered_label: if russian {
                "Доступен"
            } else {
                "Available"
            }
            .into(),
            choose_file_button: if russian {
                "Выбрать..."
            } else {
                "Select..."
            }
            .into(),
            choose_files_option: if russian { "Файлы..." } else { "Files..." }.into(),
            choose_folder_option: if russian {
                "Папка..."
            } else {
                "Folder..."
            }
            .into(),
            clear_selection_button: if russian { "Очистить" } else { "Clear" }.into(),
            drop_hint: SharedString::default(),
            no_file_selected: SharedString::default(),
            send_file_button: if russian {
                "Отправить"
            } else {
                "Send"
            }
            .into(),
            incoming_heading: if russian {
                "Входящий запрос"
            } else {
                "Incoming"
            }
            .into(),
            sender_label: if russian {
                "Отправитель"
            } else {
                "Sender"
            }
            .into(),
            size_label: if russian { "Размер" } else { "Size" }.into(),
            destination_dir_label: if russian {
                "Сохранить в"
            } else {
                "Save to"
            }
            .into(),
            choose_folder_button: if russian {
                "Выбрать папку"
            } else {
                "Choose folder"
            }
            .into(),
            change_folder_button: if russian {
                "Изменить"
            } else {
                "Change"
            }
            .into(),
            offer_files_button: if russian {
                "Список файлов"
            } else {
                "Files"
            }
            .into(),
            offer_files_heading: if russian {
                "Список файлов"
            } else {
                "Files"
            }
            .into(),
            offer_files_count_label: if russian { "Файлов" } else { "Files" }.into(),
            offer_folders_count_label: if russian { "Папок" } else { "Folders" }.into(),
            offer_total_size_label: if russian { "Всего" } else { "Total" }.into(),
            accept_button: if russian { "Принять" } else { "Accept" }.into(),
            reject_button: if russian {
                "Отклонить"
            } else {
                "Decline"
            }
            .into(),
            reject_reason_default: if russian {
                "Отклонено"
            } else {
                "Declined"
            }
            .into(),
            direction_outgoing: if russian {
                "Отправка"
            } else {
                "Outgoing"
            }
            .into(),
            direction_incoming: if russian { "Приём" } else { "Incoming" }.into(),
            transfer_offered_prefix: if russian {
                "Предложено"
            } else {
                "Offered"
            }
            .into(),
            transfer_sending_prefix: if russian {
                "Передается"
            } else {
                "Sending"
            }
            .into(),
            transfer_receiving_prefix: if russian {
                "Скачивается"
            } else {
                "Downloading"
            }
            .into(),
            transfer_sent_prefix: if russian { "Передано" } else { "Sent" }.into(),
            transfer_received_prefix: if russian {
                "Скачано"
            } else {
                "Downloaded"
            }
            .into(),
            transfer_files_word: if russian { "файлов" } else { "files" }.into(),
            transfer_verifying_prefix: "BLAKE3".into(),
            transfer_all_sent: "OK".into(),
            transfer_all_received: "OK".into(),
            transfer_skipped_label: if russian {
                "Пропущено"
            } else {
                "Skipped"
            }
            .into(),
            transfer_resumed_label: if russian {
                "Докачано"
            } else {
                "Resumed"
            }
            .into(),
            transfer_report_button: if russian { "Отчёт" } else { "Report" }.into(),
            transfer_report_heading: if russian { "Отчёт" } else { "Report" }.into(),
            transfer_report_saved_to_label: if russian {
                "Сохранено в"
            } else {
                "Saved to"
            }
            .into(),
            transfer_report_open_folder_button: if russian { "Открыть" } else { "Open" }.into(),
            transfer_report_hash_label: "BLAKE3".into(),
            cancel_button: if russian {
                "Отменить"
            } else {
                "Cancel"
            }
            .into(),
            dismiss_button: if russian { "Скрыть" } else { "Hide" }.into(),
            stage_preparing: "...".into(),
            stage_waiting_decision: "...".into(),
            stage_reconnecting: if russian {
                "Восстановление соединения..."
            } else {
                "Reconnecting..."
            }
            .into(),
            stage_cancelled: if russian {
                "Отменено"
            } else {
                "Cancelled"
            }
            .into(),
            stage_failed_prefix: if russian { "Ошибка" } else { "Error" }.into(),
            invalid_address_notice: "Multiaddr".into(),
            settings_button: if russian {
                "Настройки"
            } else {
                "Settings"
            }
            .into(),
            settings_heading: if russian {
                "Настройки"
            } else {
                "Settings"
            }
            .into(),
            settings_section_general: if russian { "Главное" } else { "General" }.into(),
            settings_section_network: if russian { "Сеть" } else { "Network" }.into(),
            settings_section_appearance: if russian {
                "Внешний вид"
            } else {
                "Appearance"
            }
            .into(),
            settings_download_dir_label: "Download".into(),
            settings_download_dir_placeholder: "System".into(),
            settings_storage_mode_label: "Storage".into(),
            settings_storage_system: "System".into(),
            settings_storage_current: "App".into(),
            settings_listen_addr_label: "Listen".into(),
            settings_listen_addr_placeholder: "/ip4/0.0.0.0/tcp/0".into(),
            settings_history_limit_label: "History limit".into(),
            settings_history_limit_placeholder: "(optional)".into(),
            settings_chunk_size_label: "Chunk size".into(),
            settings_storage_mode_hint: SharedString::default(),
            settings_history_limit_hint: SharedString::default(),
            settings_listen_addr_hint: SharedString::default(),
            settings_signaling_url_hint: SharedString::default(),
            settings_ws_encryption_hint: SharedString::default(),
            settings_chunk_size_hint: SharedString::default(),
            settings_import_theme_tooltip: SharedString::default(),
            settings_import_locale_tooltip: SharedString::default(),
            settings_open_themes_tooltip: SharedString::default(),
            settings_open_locales_tooltip: SharedString::default(),
            asset_version_mismatch_heading: "Version mismatch".into(),
            asset_version_mismatch_body: SharedString::default(),
            asset_version_file_label: "File".into(),
            asset_version_app_label: "Peerly".into(),
            asset_apply_anyway_button: "Apply".into(),
            asset_import_failed_prefix: "Error".into(),
            asset_imported_notice: "Applied".into(),
            theme_fallback_notice_prefix: if russian {
                "Тема не загружена"
            } else {
                "Theme fallback"
            }
            .into(),
            locale_fallback_notice_prefix: if russian {
                "Перевод не загружен"
            } else {
                "Locale fallback"
            }
            .into(),
            settings_save_button: if russian {
                "Сохранить"
            } else {
                "Save"
            }
            .into(),
            settings_saved_notice: "OK".into(),
            signaling_disabled: "Signaling off".into(),
            signaling_connecting: "Signaling...".into(),
            signaling_unavailable: "Signaling unavailable".into(),
            signaling_connected_prefix: "Signaling".into(),
            signaling_host_fallback: "signaling".into(),
            signaling_code_placeholder: "XXXX-XXXX-XXXX".into(),
            peer_source_mdns: "mDNS".into(),
            peer_source_signaling: "Signaling".into(),
            peer_source_direct: "Direct".into(),
            history_button: if russian { "История" } else { "History" }.into(),
            contacts_button: if russian {
                "Контакты"
            } else {
                "Contacts"
            }
            .into(),
            history_heading: if russian { "История" } else { "History" }.into(),
            history_empty: SharedString::default(),
            history_clear_button: if russian { "Очистить" } else { "Clear" }.into(),
            history_status_completed: "OK".into(),
            history_status_cancelled: "Cancelled".into(),
            history_status_failed: "Error".into(),
            history_duration_label: "Time".into(),
            history_speed_label: "Speed".into(),
            contacts_heading: if russian {
                "Контакты"
            } else {
                "Contacts"
            }
            .into(),
            contacts_empty: SharedString::default(),
            contact_name_placeholder: "Name".into(),
            contact_target_placeholder: "PeerId".into(),
            contact_add_button: "Add".into(),
            contact_fill_selected_button: "Use selected".into(),
            contact_connect_button: "Connect".into(),
            contact_select_button: "Select".into(),
            contact_no_address_notice: SharedString::default(),
            contact_connecting_notice: SharedString::default(),
            contact_saved_notice: "OK".into(),
            contact_offline_label: "Offline".into(),
            contact_invalid_peer_id_notice: "Invalid PeerId".into(),
            settings_signaling_url_label: "Signaling".into(),
            settings_signaling_url_placeholder: "(optional)".into(),
            settings_allow_insecure_ws_label: "WS".into(),
            settings_allow_insecure_enabled: "No encryption".into(),
            settings_allow_insecure_disabled: "wss://".into(),
            unit_bytes: if russian { "Б" } else { "B" }.into(),
            unit_kib: if russian { "КиБ" } else { "KiB" }.into(),
            unit_mib: if russian { "МиБ" } else { "MiB" }.into(),
            unit_gib: if russian { "ГиБ" } else { "GiB" }.into(),
            unit_ms: if russian { "мс" } else { "ms" }.into(),
            unit_sec: if russian { "с" } else { "s" }.into(),
            unit_min: if russian { "м" } else { "m" }.into(),
            unit_hour: if russian { "ч" } else { "h" }.into(),
            unit_per_sec_suffix: if russian { "/с" } else { "/s" }.into(),
        }
    }

    /// Разбирает и строго валидирует TOML-строку локализации.
    pub fn parse_str(content: &str, path: &Path) -> Result<Self, PeerlyError> {
        let locale: Self = toml::from_str(content).map_err(|source| App::InvalidLocale {
            path: path.to_path_buf(),
            reason: source.to_string(),
        })?;
        if locale.version.trim().is_empty() {
            return Err(App::InvalidLocale {
                path: path.to_path_buf(),
                reason: "missing or empty 'version' field".into(),
            }
            .into());
        }
        if locale.name.trim().is_empty() {
            return Err(App::InvalidLocale {
                path: path.to_path_buf(),
                reason: "missing or empty 'name' field".into(),
            }
            .into());
        }
        Ok(locale)
    }

    /// Загружает пользовательскую локализацию из TOML-файла с проверкой лимита размера.
    pub fn load(path: &Path) -> Result<Self, PeerlyError> {
        let content = read_toml_with_size_limit(path, |p, reason| {
            App::InvalidLocale { path: p, reason }.into()
        })?;

        Self::parse_str(&content, path)
    }
}

/// Результат сканирования каталога пользовательских локализаций.
#[derive(Debug, Clone)]
pub struct LocaleDiscovery {
    /// Список встроенных и успешно загруженных пользовательских локалей.
    pub locales: Vec<UiLocale>,
    /// Диагностические предупреждения для пропущенных повреждённых файлов.
    pub warnings: Vec<String>,
}

/// Подготовленный к импорту пользовательский файл перевода после строгой валидации.
#[derive(Debug, Clone)]
pub struct PreparedCustomLocale {
    /// Провалидированная схема перевода из TOML.
    pub locale: UiLocale,
    /// Исходное содержимое TOML-файла для копирования в каталог приложения.
    pub raw_toml: String,
    /// Безопасное имя файла внутри `<app_dir>/locales`.
    pub file_name: String,
}

/// Читает и строго валидирует выбранный пользователем `.toml` перевода до копирования.
pub fn prepare_custom_locale_import(
    source_path: &Path,
) -> Result<PreparedCustomLocale, PeerlyError> {
    let raw_toml = read_toml_with_size_limit(source_path, |p, reason| {
        App::InvalidLocale { path: p, reason }.into()
    })?;
    let locale = UiLocale::parse_str(&raw_toml, source_path)?;
    let file_name =
        sanitize_custom_toml_filename(source_path, &["ru.toml", "en.toml"], "custom-locale");

    Ok(PreparedCustomLocale {
        locale,
        raw_toml,
        file_name,
    })
}

/// Копирует проверенный файл перевода в каталог приложения и загружает его уже оттуда.
pub fn install_custom_locale(
    prepared: &PreparedCustomLocale,
    locales_dir: &Path,
) -> Result<(PathBuf, UiLocale), PeerlyError> {
    let dest_path = install_custom_asset_file(
        &prepared.raw_toml,
        &prepared.file_name,
        locales_dir,
        |p, r| App::InvalidLocale { path: p, reason: r }.into(),
    )?;
    let locale = UiLocale::load(&dest_path)?;
    Ok((dest_path, locale))
}

/// Сканирует каталог `<app_dir>/locales` на наличие `.toml` файлов локализации.
pub fn discover_locales(locales_dir: &Path) -> LocaleDiscovery {
    let mut locales = vec![UiLocale::russian_default(), UiLocale::english_default()];
    let mut warnings = Vec::new();

    for path in read_custom_toml_files(locales_dir, &mut warnings, "locales") {
        match UiLocale::load(&path) {
            Ok(locale) => locales.push(locale),
            Err(err) => {
                tracing::warn!(%err, path = %path.display(), "Skipping invalid locale TOML");
                let file_label = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("locale.toml");
                warnings.push(format!("{file_label}: {err}"));
            }
        }
    }

    LocaleDiscovery { locales, warnings }
}

/// Форматирует размер в байтах в человекочитаемую строку с учётом активной локали.
pub fn format_bytes(bytes: u64, locale: &UiLocale) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

    let value = bytes as f64;
    if bytes < 1024 {
        format!("{bytes} {}", locale.unit_bytes)
    } else if bytes < 1024 * 1024 {
        format!("{:.1} {}", value / KIB, locale.unit_kib)
    } else if bytes < 1024 * 1024 * 1024 {
        format!("{:.2} {}", value / MIB, locale.unit_mib)
    } else {
        format!("{:.2} {}", value / GIB, locale.unit_gib)
    }
}

/// Форматирует длительность передачи в миллисекундах в компактную строку с учётом локали.
pub fn format_duration(duration_ms: u64, locale: &UiLocale) -> String {
    if duration_ms < 1_000 {
        return format!("{duration_ms} {}", locale.unit_ms);
    }
    if duration_ms < 60_000 {
        return format!("{:.1} {}", duration_ms as f64 / 1000.0, locale.unit_sec);
    }

    let total_secs = duration_ms / 1_000;
    let hours = total_secs / 3_600;
    let mins = (total_secs % 3_600) / 60;
    let secs = total_secs % 60;
    if hours > 0 {
        format!(
            "{hours} {} {mins} {} {secs} {}",
            locale.unit_hour, locale.unit_min, locale.unit_sec
        )
    } else {
        format!("{mins} {} {secs} {}", locale.unit_min, locale.unit_sec)
    }
}

/// Форматирует среднюю скорость передачи по объёму данных и затраченному времени.
pub fn format_transfer_speed(bytes: u64, duration_ms: u64, locale: &UiLocale) -> String {
    if bytes == 0 || duration_ms == 0 {
        return "—".into();
    }

    let bytes_per_sec = ((bytes as f64) * 1000.0 / (duration_ms as f64))
        .round()
        .max(1.0) as u64;
    format!(
        "{}{}",
        format_bytes(bytes_per_sec, locale),
        locale.unit_per_sec_suffix
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestDir;
    use std::fs;

    /// Проверяет валидность обоих вшитых `.toml`-файлов локализации и совпадение их версии.
    #[test]
    fn embedded_locales_parse_cleanly_and_match_version() -> Result<(), Box<dyn std::error::Error>>
    {
        let ru = UiLocale::parse_str(EMBEDDED_RU_LOCALE_TOML, Path::new("locales/ru.toml"))?;
        assert_eq!(ru.version, APP_ASSET_VERSION);
        assert_eq!(ru.name, "Русский");
        assert!(!ru.send_file_button.is_empty());

        let en = UiLocale::parse_str(EMBEDDED_EN_LOCALE_TOML, Path::new("locales/en.toml"))?;
        assert_eq!(en.version, APP_ASSET_VERSION);
        assert_eq!(en.name, "English");
        assert!(!en.send_file_button.is_empty());
        Ok(())
    }

    /// Проверяет строгий разбор, импорт в папку приложения и независимость от исходного файла.
    #[test]
    fn loads_and_installs_complete_custom_locale_from_toml()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let source_path = dir.path.join("de.toml");
        let locales_dir = dir.path.join("app_locales");

        let custom_toml = EMBEDDED_EN_LOCALE_TOML
            .replacen("name = \"English\"", "name = \"Deutsch\"", 1)
            .replacen(
                "send_file_button = \"Offer\"",
                "send_file_button = \"Anbieten\"",
                1,
            );
        fs::write(&source_path, custom_toml)?;

        let prepared = prepare_custom_locale_import(&source_path)?;
        let (installed_path, locale) = install_custom_locale(&prepared, &locales_dir)?;
        // Удаление исходного файла не влияет на скопированную локализацию.
        fs::remove_file(&source_path)?;
        assert!(installed_path.exists());
        assert_eq!(locale.name, "Deutsch");
        assert_eq!(locale.send_file_button, "Anbieten");

        let discovery = discover_locales(&locales_dir);
        assert_eq!(discovery.locales.len(), 3);
        assert!(discovery.warnings.is_empty());
        Ok(())
    }

    /// Проверяет отказ при нехватке обязательных полей и неизвестных ключах в TOML локализации.
    #[test]
    fn rejects_incomplete_and_unknown_locale_keys() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let incomplete = dir.path.join("partial.toml");
        fs::write(&incomplete, "version = \"1.0.0\"\nname = \"Partial\"\n")?;
        assert!(matches!(
            UiLocale::load(&incomplete),
            Err(PeerlyError::App(App::InvalidLocale { .. }))
        ));

        let unknown = dir.path.join("bad.toml");
        fs::write(
            &unknown,
            format!("non_existent_key = \"oops\"\n{EMBEDDED_EN_LOCALE_TOML}"),
        )?;
        assert!(matches!(
            UiLocale::load(&unknown),
            Err(PeerlyError::App(App::InvalidLocale { .. }))
        ));

        let discovery = discover_locales(&dir.path);
        assert_eq!(discovery.locales.len(), 2);
        assert_eq!(discovery.warnings.len(), 2);
        Ok(())
    }

    /// Проверяет форматирование размеров файлов с учётом активной локали.
    #[test]
    fn formats_bytes_human_readable() {
        let ru = UiLocale::russian_default();
        assert_eq!(format_bytes(0, &ru), "0 Б");
        assert_eq!(format_bytes(512, &ru), "512 Б");
        assert_eq!(format_bytes(1536, &ru), "1.5 КиБ");
        assert_eq!(format_bytes(5 * 1024 * 1024, &ru), "5.00 МиБ");
        assert_eq!(format_bytes(2 * 1024 * 1024 * 1024, &ru), "2.00 ГиБ");

        let en = UiLocale::english_default();
        assert_eq!(format_bytes(1536, &en), "1.5 KiB");
        assert_eq!(format_bytes(2 * 1024 * 1024 * 1024, &en), "2.00 GiB");
    }

    /// Проверяет форматирование длительности и средней скорости передачи.
    #[test]
    fn formats_duration_and_average_speed() {
        let ru = UiLocale::russian_default();
        assert_eq!(format_duration(0, &ru), "0 мс");
        assert_eq!(format_duration(850, &ru), "850 мс");
        assert_eq!(format_duration(12_340, &ru), "12.3 с");
        assert_eq!(format_duration(75_000, &ru), "1 м 15 с");
        assert_eq!(format_duration(3_665_000, &ru), "1 ч 1 м 5 с");

        assert_eq!(format_transfer_speed(0, 1_000, &ru), "—");
        assert_eq!(format_transfer_speed(1_024, 0, &ru), "—");
        assert_eq!(format_transfer_speed(2_048, 2_000, &ru), "1.0 КиБ/с");
        assert_eq!(
            format_transfer_speed(10 * 1024 * 1024, 2_000, &ru),
            "5.00 МиБ/с"
        );
        assert_eq!(format_transfer_speed(1, 5_000, &ru), "1 Б/с");

        let en = UiLocale::english_default();
        assert_eq!(format_duration(12_340, &en), "12.3 s");
        assert_eq!(format_transfer_speed(2_048, 2_000, &en), "1.0 KiB/s");
    }

    /// Проверяет уникализацию имени при повторном импорте кастомного файла локализации.
    #[test]
    fn installs_duplicate_custom_locale_with_unique_filename()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let src = dir.path.join("fr.toml");
        let locales_dir = dir.path.join("locales");
        fs::write(&src, EMBEDDED_EN_LOCALE_TOML)?;

        let prepared = prepare_custom_locale_import(&src)?;
        let (first_path, _) = install_custom_locale(&prepared, &locales_dir)?;
        let (second_path, _) = install_custom_locale(&prepared, &locales_dir)?;
        assert_ne!(first_path, second_path);
        assert!(first_path.exists());
        assert!(second_path.exists());
        Ok(())
    }
}
