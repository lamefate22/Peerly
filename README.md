# Peerly

![Version](https://img.shields.io/badge/version-1.0.0-1f6feb?style=flat-square)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue?style=flat-square)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.100.1-f74c00?style=flat-square&logo=rust&logoColor=white)](https://www.rust-lang.org/)
![GPUI](https://img.shields.io/badge/gpui-0.3.0-2f81f7?style=flat-square)
![GPUI-Kit](https://img.shields.io/badge/gpui--kit-1.0.0-238636?style=flat-square)
![libp2p](https://img.shields.io/badge/libp2p-0.57.1-6e40c9?style=flat-square)
![BLAKE3](https://img.shields.io/badge/blake3-1.8.9-4b5563?style=flat-square)
![Tests](https://img.shields.io/badge/tests-120%20passing-2ea043?style=flat-square)

Десктопное приложение для прямой P2P-передачи файлов и папок на Rust (`libp2p` + `blake3` + `GPUI / GPUI-Kit`).

## Возможности

- **Только прямая передача:** файловое содержимое передаётся напрямую между пирами по шифрованному каналу (`Noise` поверх `TCP/Yamux` или `QUIC`); relay-пересылка (`p2p-circuit`) и передача файлов через сервер запрещены.
- **Явное согласие и защита файлов:** приём начинается только после подтверждения получателем; существующие файлы назначения не перезаписываются молча.
- **Целостность и докачка:** потоковый `BLAKE3` на весь файл + проверка хэша каждого чанка (`128`–`1024 KiB`, по умолчанию `256 KiB`), временная запись в `.peerly_part`, атомарные метаданные докачки `.peerly_meta` и пропуск уже подтверждённых файлов в папках.
- **Устойчивое соединение:** grace-окно авто-переподключения при кратких обрывах сети с автоматическим возобновлением передачи с прерванного чанка.
- **LAN и интернет:** автообнаружение в локальной сети через `mDNS`, проброс портов через `UPnP` и опциональный сервер-регистратор ([signaling/](signaling/README.md)) с 12-символьным кодом (`XXXX-XXXX-XXXX`). При недоступности signaling приложение продолжает работать в LAN и по прямому адресу `/p2p/<PEER_ID>`.
- **Интерфейс на GPUI + GPUI-Kit:** встроенный шрифт `JetBrains Mono`, тёмная и светлая темы, русский и английский языки из `.toml` с поддержкой пользовательских тем/переводов, история передач и `--headless` режим.

## Структура workspace

| Пакет | Путь | Назначение |
|---|---|---|
| `Peerly` | `.` | Клиентское приложение (`GPUI + GPUI-Kit` и `--headless` режим) |
| `peerly-signaling` | [signaling/](signaling/README.md) | WebSocket / UDP-echo сервер-регистратор (инструкция по TLS через DuckDNS + Caddy) |
| `signaling-proto` | [signaling-proto/](signaling-proto/Cargo.toml) | Протокол обмена с signaling-сервером, валидация кодов и лимиты |

## Быстрый старт

Требуется установленный **Rust (edition 2024)**.

Запуск GUI:
```bash
cargo run
```

Запуск двух независимых экземпляров на одном ПК:
```bash
cargo run -- --data-dir ./peer-a --listen /ip4/127.0.0.1/tcp/0
cargo run -- --data-dir ./peer-b --listen /ip4/127.0.0.1/tcp/0
```

Доступные CLI-флаги клиента:
- `--config <PATH>` — путь к TOML-конфигу (приоритет выше `PEERLY_CONFIG` и `<data_dir>/config.toml`);
- `--data-dir <PATH>` — рабочий каталог узла (`identity.key`, `config.toml`, `logs/`, `themes/`, `locales/`);
- `--listen <MULTIADDR>` — прямой адрес прослушивания только на текущий запуск;
- `--connect <MULTIADDR>` — прямое подключение при старте (`/ip4/.../p2p/<PEER_ID>`);
- `--headless` — консольный запуск без графического интерфейса.

## Кастомизация (темы и языки)

Встроенные пресеты ([themes/](themes/), [locales/](locales/)) вшиты в бинарник. Для подключения собственных вариантов скопируйте `.toml`-файлы через окно настроек или поместите их в каталог данных приложения:
- `themes/*.toml` — пользовательские цветовые палитры (`version = "1.0.0"`);
- `locales/*.toml` — пользовательские файлы локализации (`version = "1.0.0"`).

## Проверки

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets
cargo test --workspace
```
