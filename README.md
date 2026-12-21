<p align="center">
  <img src="pic/logo.jpg" alt="logo" width="300">
</p>

<h1 align="center">shampoore</h1>

<p align="center">
  <em>Модульная платформа для прокси-туннелирования.</em>
</p>

<p align="center">
  <a href="https://github.com/Esteviredzu/shampoore/releases"><img src="https://img.shields.io/github/v/release/Esteviredzu/shampoore?style=flat-square" alt="Release"></a>
  <a href="https://go.dev/"><img src="https://img.shields.io/badge/Go-1.23+-00ADD8?style=flat-square&logo=go" alt="Go Version"></a>
  <a href="https://github.com/Esteviredzu/shampoore/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-AGPL--v3-green?style=flat-square" alt="License"></a>
</p>


> **Дисклеймер:** проект предоставляется «как есть» для исследовательских и образовательных целей. Автор не несёт ответственности за использование в нарушение законодательства или условий сторонних сервисов. Используя код, вы берёте ответственность на себя.

---

## Обзор

**shampoore** позволяет строить защищённые прокси-туннели поверх произвольных сетевых транспортов.

В состав входят:
* **Ядро (`internal/`, `mobile/`)** - транспорты, мультиплексор, шифрование и агрегаторы транспортов.
* **`shampoore-server`** - серверный демон выходной ноды.
* **`shampoore-relay`** - промежуточный шлюз-ретранслятор.
* **`shampoore-client`** - CLI-клиент;
* **`shampoore-node-agent`** - фоновый агент на нодах для синхронизации пользователей и телеметрии;
* **`shampoore-panel`** - веб-панель.


---

## Архитектура

<p align="center">
  <img src="pic/schema.png" alt="Архитектура shampoore" width="700">
</p>

* **Входной шлюз (`Relay`)** - промежуточный транспортный узел.
* **Выходная нода (`Exit` / `shampoore-server`)** - конечная точка туннеля. Расшифровывает трафик, проверяет лимиты и срок подписки пользователя, фильтрует соединения по профилям правил (домены, SNI, IP/CIDR) и выпускает пакеты в интернет.
* **Агент ноды (`shampoore-node-agent`)** - каждые 5 секунд отправляет статистику трафика и метрики ресурсов сервера (CPU, RAM, диск) в панель.
* **Панель управления (`shampoore-panel`)** - панель управления, из неё входные и выходные ноды раскатываются на серверы по SSH. Если у машины с панелью нет белого IP, не будут работать онлайн-подписки по HTTPS и счётчик трафика, но оффлайн-бандлы (`shampoore://`) можно передавать на устройства вручную.


---

## Транспорты

Транспорт - это сменный модуль, который отвечает за передачу байтов. Всё остальное - универсально. 

В проекте используются два подхода к маскировке:
* **Туннелирование внутри сервиса** (`silo`, `yandex`, `livekit_datachannel`) - трафик кладётся прямо в легитимные объекты, сообщения или медиапотоки существующего API.
* **Мимикрия под реальное подключение** (`jellyfin`, `sws`) - соединение имитирует поведение живого веб-приложения или стримингового плеера: выравнивает размеры пакетов, подбирает интервалы и отдаёт настоящую веб страницу при заходе на сайт.

| Транспорт | Описание |
| :--- | :--- |
| **`jellyfin`** | Мимикрия под стриминг видео в Jellyfin поверх HTTPS. Исходящий трафик упаковывается в JSON плеера, входящий идёт чанками как бинарный видеопоток. |
| **`yandex`** | Трафик упаковывается в запросы к публичному Socket.IO API Яндекс Доски. |
| **`yandex_telemost_raw`** | Данные обзаводятся заголовками VP8 и идут как видео в звонке. |
| **`yandex_telemost_squares`** | Создаёт реальный видеопоток с сеткой квадратов, в которые закодирован трафик. |
| **`livekit_datachannel`** | Трафик поверх LiveKit DataChannel в WebRTC-звонке: браузерный uTLS на сигнализации, TURN/TLS, публикация Opus-трека (`m=audio`) и сайт-заглушка на домене. |
| **`silo`** | Данные складываются как объекты в S3-хранилище. Клиент пишет объект, сервер читает, и наоборот. |
| **`multi`** | Агрегатор, собирает несколько транспортов в один канал. Умеет работать в режимах `flowmux` и `bond`. |
| **`sws`** | Трафик внутри WebSocket (`TLS in TLS`). Для скрытия паттерна используются батчинг, рандомный паддинг, и синхронизированный с профилем трафика сайт-заглушка. |

---

### Устройство канала

Каждый транспорт несёт непрозрачные сообщения; общая цепочка выглядит так:

```
SOCKS5 / TUN -> мультиплексор (TUN1) -> SecurePipe (SPV2/SPV3) -> транспортный кадр -> провод
```

- **Мультиплексор** превращает потоки в кадры `TUN1` (заголовок 30 байт) и
  собирает их обратно. Работает одинаково поверх любого транспорта.
- **SecurePipe** шифрует канал ровно один раз на атомарный транспорт
  (XChaCha20-Poly1305, per-user ключ). `bond`/`flowmux` не накладывают второе
  шифрование.
- **Транспорт** задаёт, как байты едут по проводу. У части транспортов есть
  собственные движки и форматы доставки (`HST1` в `shttps`, `SWFT` в `sws`,
  `KCP` поверх WebRTC в `meet`), у `yandex` поверх Socket.IO стоит надёжная
  сессия `RSB2`, а `livekit_datachannel` и `silo` своего протокола доставки не
  имеют - `livekit_datachannel` полагается на штатный SCTP, а `silo` пишет
  нумерованные записи в S3.

Граница "движок <-> транспорт": движок отвечает только за механику канала
(framing, паддинг, батчинг, backpressure, восстановление), транспорт - за
профиль трафика (размеры, тайминги, форма потока) и сайт-заглушку. Один движок
может нести несколько транспортов (`shttps` -> `jellyfin`), но профиль и decoy у
каждого свои.

---

## Агрегация каналов

Когда транспортов больше одного, трафик нужно как-то между ними распределить. В проекте два режима, и они решают разные задачи.

<p align="center">
  <img src="pic/strategy.png" alt="Стратегии агрегации" width="700">
</p>

### `flowmux`
Размазывает потоки между транспортами. У каждого транспорта своя задержка и пропускная способность, поэтому `flowmux` считает для каждого `score` и отправляет новые потоки туда, где сейчас лучше. Если транспорт начинает тупить, его `score` проседает, и трафик уходит на соседей. Быстрый, если много параллельных соединений, но не даст сумму скоростей транспортов на одном.

### `bond`
Склеивает несколько транспортов в один канал. Теоретически даёт сумму скоростей - идеальный вариант, но мы не в идеальном мире. По факту иногда ведёт себя непредсказуемо и проседает по скорости, из-за HOL (Head of line blocking). Но в тестах работает в целом нормально.

---

## Правила (shampoore rules)

На выходной ноде и на клиенте работает один движок правил. Список читается сверху вниз до первого совпадения; селекторы совместимы с Xray, действие задаётся префиксом (`proxy`, `direct`, `block`).
Поддерживаются селекторы `geosite:`, `geoip:`, `domain:`, `full:`, `keyword:`, `regexp:`, суффиксы (`.ru`, `.su`) и обычные IP/CIDR.

### Пример правил для России 

#### Клиент

Блокирует рекламу, пускает российские ресурсы и трафик по локальной сети вне туннеля, всё остальное в туннель:

```text
block geosite:category-ads-all
direct geoip:private
direct domain:ru
direct domain:xn--p1ai
direct domain:su
direct geosite:category-ru
direct geoip:ru
```

#### Сервер

Полностью блокирует рекламу, трафик локальной сети и российские ресурсы:

```text
block geosite:category-ads-all
block geoip:private
block domain:ru
block domain:xn--p1ai
block domain:su
block geosite:category-ru
block geoip:ru
```

### Как это устроено

- **Источники и сборка:** по умолчанию используются `geosite.dat` и `geoip.dat` от [Loyalsoldier](https://github.com/Loyalsoldier/v2ray-rules-dat). Панель и клиент берут текстовый список правил, вырезают только нужные категории и сжимают всё в компактный `.shrules`.
- **Как работает фильтрация:**
  - **По открытому DNS (`:53`):** клиент перехватывает запросы и сразу применяет правила. `block` отдаёт `0.0.0.0`, `direct` резолвит через DNS из настроек вашей системы мимо туннеля, `proxy` шлёт запрос в туннель.
  - **По трафику (если включён DoH / DoT или соединение идёт сразу по IP):** перехват DNS тут не сработает, так как запросы зашифрованы или их не было. В этом случае клиент достаёт домен из **TLS SNI** или заголовка **HTTP `Host`** первого пакета и маршрутизирует соединение по правилам. Если домена нет, срабатывают правила по IP.

---

## Быстрый старт

Поддерживаются системы на базе Linux с `systemd`.

```bash
curl -fsSL https://github.com/Esteviredzu/shampoore/releases/latest/download/install.sh | sudo bash
```

Скрипт сам создаст пользователя `shampoore`, положит бинарники в `/opt/shampoore/bin`, сгенерирует токен доступа и запустит `systemd`-сервис с автозапуском.

### Доступ к панели

После установки панель слушает только `127.0.0.1:8080`, снаружи её не видно. Заходить нужно через SSH-туннель:

```bash
ssh -L 8080:127.0.0.1:8080 user@server
```

Дальше открываете `http://127.0.0.1:8080` и попадаете в панель.

<details>
<summary><strong>Удаление</strong></summary>

```bash
sudo /opt/shampoore/uninstall.sh --purge
```

</details>

---

## Клиент и Android SDK

### CLI-клиент

Клиент для Linux: режимы `socks` и `tun`, хранение подписок, явные файлы правил.
Подписки лежат в `~/.config/shampoore/subscriptions.json`
(переопределяется через `$SHAMPOORE_CONFIG_DIR`).

#### Подписки и запуск

```bash
# Добавить подписку по ссылке с панели, сжатым бандлом или из stdin
shampoore-client subscriptions add https://panel.example.com/sub/<token>
shampoore-client subscriptions add 'shampoore://eJx...' --name home
curl -s https://panel.example.com/sub/<token> | shampoore-client subscriptions add - --name work

# Посмотреть доступные маршруты и их номера
shampoore-client routes

# SOCKS5-прокси на 127.0.0.1:1080 (по умолчанию, без root)
shampoore-client run -n 1

# Системный VPN (TUN)
sudo shampoore-client run -n 1 --mode tun
```

Если в подписке только один маршрут, `-n` можно опустить. Если подписок
несколько — выберите нужную через `-s <имя>` или задайте основную командой
`shampoore-client subscriptions use <имя>`. Без подписки вообще:
`shampoore-client run -c config.json` или `-c 'shampoore://eJx...'`.

#### Правила: один текстовый файл, одна команда компиляции

В CLI нет встроенных списков правил и нет автоматической загрузки баз: вы
сами скачиваете `geosite.dat`/`geoip.dat`, пишете текстовый файл и компилируете
его в `.shrules`.

```bash
# 1. Скачать базы (нужны только для селекторов geosite:/geoip:)
wget https://raw.githubusercontent.com/Loyalsoldier/v2ray-rules-dat/release/geosite.dat
wget https://raw.githubusercontent.com/Loyalsoldier/v2ray-rules-dat/release/geoip.dat

# 2. Написать свои правила
cat > rules.txt <<'RULES'
block geosite:category-ads-all
bypass geoip:ru
proxy domain:example.com
bypass 192.168.0.0/16
RULES

# 3. Скомпилировать: текст + каталоги -> .shrules
shampoore-client rules compile --in rules.txt --out rules.shrules --catalog .

# 4. Запустить с правилами
shampoore-client run -n 1 --rules rules.shrules
```

`--rules` принимает и готовый `.shrules`, и обычный текстовый файл с доменами
и IP — текст разбирается на месте, без каталогов. Флаг можно повторять:

```bash
shampoore-client run -n 1 --rules rules.shrules --rules extra-domains.txt
```

Без `--rules` клиент работает без фильтрации: весь трафик идёт в туннель.
Синтаксис строк тот же, что в Android-клиенте: `block`/`bypass`/`proxy` плюс
`geosite:`, `geoip:`, `domain:`, `full:`, `keyword:`, `regexp:` или CIDR.

Проверить, что базы на месте и окружение готово: `shampoore-client doctor`.

#### Основные флаги `run` и диагностика

| Флаг / команда | Назначение |
| :--- | :--- |
| `--mode socks\|tun` | Режим работы (`socks` по умолчанию, `tun` для системного VPN) |
| `--socks-listen <addr:port>` | Адрес локального SOCKS5-прокси (по умолчанию `127.0.0.1:1080`) |
| `--rules <путь>` | Файл правил `.shrules` или текст (повторяемый, по умолчанию без фильтрации) |
| `--block-quic` | Блокировать UDP 443 (QUIC), чтобы браузеры шли через TCP |
| `--no-dns` | Отключить встроенный перехват и резолвинг DNS |
| `shampoore-client doctor` | Проверить окружение: права, `/dev/net/tun`, базы, подписки |
| `shampoore-client status` | Показать подписки и маршруты |

Полный список флагов TUN, DoH и логирования: `shampoore-client run -h`.


### Android-клиент

[shampoore-android](https://github.com/Esteviredzu/shampoore-android). Использует `shampoore.aar` из этого репо, работает как VPN-клиент, импортирует конфиги `shampoore://`, поддерживает фильтрацию по правилам (домены, IP/CIDR) и по приложениям.

### Android SDK

Для мобильных приложений доступна скомпилированная библиотека AAR. Скачайте `shampoore.aar` из раздела Releases и положите в `app/libs/`.

```kotlin
// app/build.gradle.kts
implementation(files("libs/shampoore.aar"))
```

Минимальный пример:

```kotlin
import mobile.Mobile

// Запуск в режиме VPN, передав файловый дескриптор TUN
val err = Mobile.startClientVPN(configUrl, tunFd, 1500)
if (err.isNotEmpty()) {
    // Обработка ошибки
}

// Статистика
val statsJson = Mobile.getStats()

// Подписка /sub/<token> -> список shampoore:// ссылок (JSON приходит из панели)
val links = Mobile.configLinks(subscriptionJson)
```

---

<details>
<summary><strong>Кому очень интересно и не лень почитать</strong></summary>

Подробное описание лежит рядом с кодом: протоколы универсальных слоёв, движки и конкретные транспорты.

| Уровень | Почитать |
| :--- | :--- |
| Мультиплексор (`TUN1`) | [internal/multiplexing/README.md](internal/multiplexing/README.md) |
| Шифрование (`SPV2`/`SPV3`) | [internal/core/security/README.md](internal/core/security/README.md) |
| Надёжная доставка (`RSB2`, KCP) | [internal/core/reliability/README.md](internal/core/reliability/README.md) |
| Агрегация (`bond`, `flowmux`) | [internal/multipipe/README.md](internal/multipipe/README.md) |

| Движок | Почитать |
| :--- | :--- |
| `shttps` (HTTPS-мимикрия, `HST1`) | [internal/transport/engine/shttps/README.md](internal/transport/engine/shttps/README.md) |
| `sws` (`SWFT`, WebSocket-канал) | [internal/transport/engine/sws/README.md](internal/transport/engine/sws/README.md) |
| `meet` (конференц-медиа) | [internal/transport/engine/meet/README.md](internal/transport/engine/meet/README.md) |

| Транспорт | Почитать |
| :--- | :--- |
| `sws` | [internal/transport/sws/README.md](internal/transport/sws/README.md) |
| `jellyfin` | [internal/transport/jellyfin/README.md](internal/transport/jellyfin/README.md) |
| `silo` | [internal/transport/silo/README.md](internal/transport/silo/README.md) |
| `livekit_datachannel` | [internal/transport/livekit_datachannel/README.md](internal/transport/livekit_datachannel/README.md) |
| `yandex` | [internal/transport/yandex/README.md](internal/transport/yandex/README.md) |
| `yandex_telemost_raw` | [internal/transport/yandex_telemost_raw/README.md](internal/transport/yandex_telemost_raw/README.md) |
| `yandex_telemost_squares` | [internal/transport/yandex_telemost_squares/README.md](internal/transport/yandex_telemost_squares/README.md) |

Как написать и подключить свой транспорт - [internal/transport/README.md](internal/transport/README.md).

</details>

---

## О проекте
Я вдохновился [olcrtc](https://github.com/openlibrecommunity/olcrtc) и [OpenFlux](https://github.com/p1neapplexpress/OpenFlux) и захотел наколхозить что-то своё.