# Peerly Signaling Registrar (`peerly-signaling`)

Сервер-регистратор для координации прямых P2P-подключений между клиентами Peerly вне локальной сети.
Через сервер **не проходят** файлы, их имена, размеры или BLAKE3-хэши — только временные 12-символьные коды (`XXXX-XXXX-XXXX`) и кандидаты сетевых адресов.

---

## Быстрый запуск в продакшене (DuckDNS + systemd + Caddy)

### Шаг 1. Бесплатный домен на DuckDNS (или свой домен)
1. Перейдите на <https://www.duckdns.org/> и войдите удобным способом (GitHub / Google).
2. В поле **sub domain** введите имя (например, `my-peerly-node`) и нажмите **add domain**.
3. В поле **current ip** укажите внешний IPv4 вашего сервера/VPS и нажмите **update ip**.
   Вы получите домен вида `my-peerly-node.duckdns.org`.

> Проверьте, что домен уже резолвится в IP вашего сервера:
> ```bash
> getent ahostsv4 my-peerly-node.duckdns.org
> ```

### Шаг 2. Порты на сервере (Firewall)
Откройте в файрволе / панели VPS:
- `80/tcp` и `443/tcp` — для **Caddy** (автоматическое получение и продление сертификатов Let's Encrypt, WebSocket `wss://`);
- `9001/udp` — для **UDP-echo зонда** (помогает клиентам за роутером определить внешний IPv4 и понять, сохраняет ли NAT номер порта).

> Порт `9000/tcp` наружу открывать **не нужно** — `peerly-signaling` слушает только на `127.0.0.1:9000`, а внешние `wss://`-подключения принимает Caddy.

Пример настройки через `ufw` (Ubuntu/Debian):
```bash
sudo ufw allow 80/tcp
sudo ufw allow 443/tcp
sudo ufw allow 9001/udp
sudo ufw status
```

### Шаг 3. Установка бинарника `peerly-signaling`
Соберите бинарник прямо на сервере:
```bash
cargo build --release -p peerly-signaling
sudo install -m 755 target/release/peerly-signaling /usr/local/bin/peerly-signaling
```
*(Либо загрузите на сервер готовый Linux-бинарник, собранный локально через [docker/Dockerfile.linux](../docker/Dockerfile.linux), и также скопируйте в `/usr/local/bin/peerly-signaling` с `chmod 755`.)*

Создайте отдельного системного пользователя без оболочки входа:
```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin peerly
```

### Шаг 4. Запуск `peerly-signaling` фоновым сервисом (`systemd`)
1. Скопируйте шаблон [peerly-signaling.service.example](peerly-signaling.service.example) в `/etc/systemd/system/peerly-signaling.service`:
   ```bash
   sudo cp signaling/peerly-signaling.service.example /etc/systemd/system/peerly-signaling.service
   ```
   Если вы используете нестандартные порты или TTL, отредактируйте строку `ExecStart`:
   - `--ws-listen 127.0.0.1:9000` — локальный адрес WebSocket-сервера (за Caddy);
   - `--udp-listen 0.0.0.0:9001` — внешний UDP-порт для эхо-зонда;
   - `--trust-proxy` — **обязателен за Caddy/Nginx**, иначе сервер будет видеть IP всех клиентов как `127.0.0.1` вместо реального публичного IPv4;
   - `--ttl-secs 90` — опциональное время жизни регистрации без heartbeat (минимум `15`).

2. Активируйте и запустите сервис:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now peerly-signaling
   sudo systemctl status peerly-signaling
   ```

3. Просмотр логов в реальном времени:
   ```bash
   sudo journalctl -u peerly-signaling -f
   ```

*(Все параметры также можно задавать через переменные окружения: `SIGNALING_WS_LISTEN`, `SIGNALING_UDP_LISTEN`, `SIGNALING_UDP_ECHO_PORT`, `SIGNALING_TTL_SECS`, `SIGNALING_TRUST_PROXY`, `SIGNALING_TLS_CERT`, `SIGNALING_TLS_KEY`.)*

### Шаг 5. Установка и запуск Caddy как сервиса (авто-TLS `wss://`)
1. Установите **Caddy** из официального репозитория (<https://caddyserver.com/docs/install>):
   - Ubuntu / Debian:
     ```bash
     sudo apt install -y debian-keyring debian-archive-keyring apt-transport-https curl
     curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' | sudo gpg --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
     curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' | sudo tee /etc/apt/sources.list.d/caddy-stable.list
     sudo apt update && sudo apt install -y caddy
     ```

2. Настройте `/etc/caddy/Caddyfile` на основе [Caddyfile.example](Caddyfile.example), заменив `your-subdomain.duckdns.org` на ваш домен:
   ```caddyfile
   my-peerly-node.duckdns.org {
       reverse_proxy 127.0.0.1:9000
   }
   ```
   *(Caddy автоматически проксирует WebSocket-заголовки `Upgrade` / `Connection` и передаёт `X-Forwarded-For` на `127.0.0.1:9000`.)*

3. Проверьте конфиг, включите автозапуск и примените настройки:
   ```bash
   sudo caddy validate --config /etc/caddy/Caddyfile
   sudo systemctl enable --now caddy
   sudo systemctl reload caddy
   sudo systemctl status caddy
   ```

4. Логи и хранение сертификатов:
   ```bash
   sudo journalctl -u caddy -f
   ```
   Сертификаты и приватные ключи Let's Encrypt Caddy хранит локально в `/var/lib/caddy/.local/share/caddy/` (доступны только пользователю `caddy`) и продлевает их автоматически.

### Шаг 6. Проверка работы сервера
1. Убедитесь, что порты слушаются ожидаемым образом (`9000/tcp` только на `127.0.0.1`, `9001/udp` на `0.0.0.0`, `80/tcp` и `443/tcp` у Caddy):
   ```bash
   sudo ss -tulnp | grep -E ':(80|443|9000|9001)\b'
   ```
2. Проверьте, что TLS-сертификат выдан:
   ```bash
   curl -I https://my-peerly-node.duckdns.org
   ```
   *(Ответ может быть `400`/`426` от WebSocket-эндпоинта — главное, что TLS-соединение установилось без ошибок сертификата.)*

### Шаг 7. Настройка и проверка на двух клиентах `Peerly` (разные сети)
1. На обоих ПК откройте **Настройки → Сеть**:
   - **Сигнальный сервер:** `wss://my-peerly-node.duckdns.org`
   - **Шифрование WS:** `Требовать шифрование`
   - Нажмите **Сохранить**.
2. В карточке **Ваши адреса** на каждом клиенте:
   - появится зелёная иконка защищённого подключения и временный код вида `K7M2-9P4Q-WR8X`;
   - над локальными адресами появятся адреса с меткой **Публичный** (подтверждённый через `UPnP` / `Identify` или синтезированный по ответу signaling).
3. Для проверки связи между разными сетями (например, домашний Wi-Fi ↔ мобильный хотспот):
   - введите код второго клиента и нажмите **Подключиться**;
   - при проблемах откройте логи клиента (`logs/peerly.log.*`) и проверьте строки:
     - `Observed IP updated from signaling` — пришёл ли реальный публичный IPv4 (если там `127.0.0.1`, проверьте флаг `--trust-proxy`);
     - `UDP echo probe completed` — `port_preserved=true` (хорошие шансы на прямой punch) или `false` (NAT меняет внешний порт — нужен UPnP или проброс порта);
     - `UPnP mapped external address` / `UPnP IGD gateway not found`;
     - `Updated signaling candidates` — какие именно адреса ушли второму пиру;
     - `Received PunchCommand from signaling server` — дошла ли команда взаимного подключения.

---

## Обновление бинарника на сервере

```bash
sudo systemctl stop peerly-signaling
sudo install -m 755 target/release/peerly-signaling /usr/local/bin/peerly-signaling
sudo systemctl start peerly-signaling
sudo systemctl status peerly-signaling
```

---

## Локальная проверка без домена и TLS

Для тестов на одном компьютере или в домашней LAN достаточно:
```bash
cargo run -p peerly-signaling -- --ws-listen 127.0.0.1:9000 --udp-listen 127.0.0.1:9001
```
В настройках обоих клиентов Peerly укажите `ws://127.0.0.1:9000`. Для локальных хостов (`127.0.0.1`, `localhost`, частные подсети LAN) `ws://` разрешён без отключения TLS-политики.
