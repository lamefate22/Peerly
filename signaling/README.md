# Peerly Signaling Registrar (`peerly-signaling`)

Сервер-регистратор для координации прямых P2P-подключений между клиентами Peerly вне локальной сети.
Через сервер **не проходят** файлы, их имена, размеры или BLAKE3-хэши — только временные 12-символьные коды (`XXXX-XXXX-XXXX`) и кандидаты сетевых адресов.

---

## Быстрый запуск через интернет с бесплатным доменом (DuckDNS + Caddy)

### Шаг 1. Бесплатный домен на DuckDNS
1. Перейдите на <https://www.duckdns.org/> и войдите удобным способом (GitHub / Google).
2. В поле **sub domain** введите имя (например, `my-peerly-node`) и нажмите **add domain**.
3. В поле **current ip** укажите внешний IPv4 вашего сервера/VPS (на котором будет работать signaling) и нажмите **update ip**.
   Вы получите готовый домен вида `my-peerly-node.duckdns.org`.

### Шаг 2. Порты на сервере (Firewall)
Откройте в файрволе / панели VPS:
- `80/tcp` и `443/tcp` — для **Caddy** и автоматического получения/продления сертификата Let's Encrypt;
- `9001/udp` — для лёгкого **UDP-echo зонда** (помогает клиентам за роутером определить внешний UDP/QUIC-порт).

> Порт `9000/tcp` наружу открывать **не нужно** — `peerly-signaling` слушает на `127.0.0.1:9000`, а внешние `wss://`-запросы принимает Caddy.

### Шаг 3. Запуск `peerly-signaling`
Соберите и запустите бинарник на сервере:
```bash
cargo build --release -p peerly-signaling
./target/release/peerly-signaling --ws-listen 127.0.0.1:9000 --udp-listen 0.0.0.0:9001
```

### Шаг 4. Запуск Caddy (автоматический TLS `wss://`)
1. Установите **Caddy** (<https://caddyserver.com/docs/install>).
2. Скопируйте [Caddyfile.example](Caddyfile.example) в `/etc/caddy/Caddyfile` и замените `your-subdomain.duckdns.org` на ваш домен:
   ```caddyfile
   my-peerly-node.duckdns.org {
       reverse_proxy 127.0.0.1:9000
   }
   ```
3. Перезапустите Caddy (`sudo systemctl reload caddy` или `caddy run`).
   Caddy сам получит доверенный сертификат Let's Encrypt, сложит ключи локально в системный каталог Caddy и будет автоматически их продлевать.

### Шаг 5. Настройка в клиенте `Peerly`
1. Откройте **Настройки** в приложении Peerly.
2. В поле **Сервер signaling (URL)** укажите:
   ```text
   wss://my-peerly-node.duckdns.org
   ```
3. Нажмите **Сохранить**. Клиент автоматически зарегистрируется и покажет в шапке временный код вида `K7M2-9P4Q-WR8X`.

---

## Локальная проверка без домена и TLS

Для тестов на одном компьютере или в домашней LAN достаточно:
```bash
cargo run -p peerly-signaling -- --ws-listen 127.0.0.1:9000 --udp-listen 127.0.0.1:9001
```
В настройках обоих клиентов Peerly укажите `ws://127.0.0.1:9000`. Для локальных хостов (`127.0.0.1`, `localhost`, частные подсети LAN) `ws://` разрешён без отключения TLS-политики.
