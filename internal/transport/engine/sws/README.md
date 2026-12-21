# engine/sws - WebSocket-канал (SWFT)

Туннель внутри одного долгого WebSocket-соединения. Снаружи - браузерная
страница, открывшая `/ws/stream` и слушающая поток тиков; внутри - кадры
`SWFT`, упакованные в text-JSON конверт.

Здесь описан движок: кадры, конверт, батчинг, паддинг, liveness, ротация и
серверная половина (релей). Профиль транспорта - панельный дескриптор, поля,
секреты, link codec и decoy-сайт - живёт в `internal/transport/sws`, см. его
README.

```
engine/sws/
|-- sws.go           регистрация движка (EngineDescriptor)
|-- config.go        Config, ApplyShapeOverrides, DefaultShape
|-- shape.go         ws-shape.json (go:embed), Shape, PadLen, PadPayload
|-- hello.go         hello-кадр и HMAC-токен комнаты
|-- transport.go     клиентская и серверная механика поверх WebSocket
|-- multiuser.go     сервер "одна комната на пользователя"
`-- relay/           серверная половина: комнаты, фид, decoy
```

## 1. Звено в цепочке

```
SOCKS5/TUN -> TUN1 -> SPV2/SPV3 -> SWFT -> JSON {type:"tick",d:b64} -> WS text
   -> TLS -> Caddy -> shampoore-relay (комната) -> exit
```

Релей **только коммутирует комнату**: он не расшифровывает трафик (ключ есть у
клиента и exit), не разбирает `SWFT` и не хранит состояние. Комната - ровно два
пира: клиент и exit.

Отличие от `httpstream`: нет Range-плана и курсора, есть живой двунаправленный
сокет; liveness держится кадрами мультиплексора, а не HTTP-таймаутами.

## 2. Путь байта

```
поток пользователя -> TUN1 DATA -> SPV2/SPV3 (SecurePipe) -> SWFT-кадр
  -> JSON-конверт -> WS text frame -> TLS -> релей -> exit -> обратно
```

Почему text-JSON, а не binary: бинарный кадр на проводе имеет сигнатуру
`SWFT`, а страница-заглушка отдаёт именно JSON-тики. Конверт делает downlink
неотличимым по типу от сайта; `SWFT`-магия внутри base64.

## 3. Кадр SWFT

Заголовок 12 байт:

```
 0    4     5      6      8            12
 +----+-----+------+------+------------+
 |SWFT| ver |flags |padLen| payloadLen |
 | 4B | 1B  | 1B   | u16  |    u32     |
 +----+-----+------+------+------------+
```

- `magic` = `SWFT`, `ver` = 1.
- `flags` - бит 0 `frameFlagBatched`.
- `padLen` - длина случайного хвоста.
- `payloadLen` - длина тела до паддинга.

Тело:

- без флага - одно сообщение как есть;
- с флагом - повтор `len u32 || сообщение` (батч).

Паддинг - `netpolicy.FillRandom`, байты случайные (не нули и не пробелы:
пробелы - только в JSON-конверте).

### Лимиты

| что | значение | источник |
| :--- | :--- | :--- |
| заголовок | 12 B | `frame.header_bytes` |
| кадр | 16 KiB | `frame.max_frame_bytes` |
| сообщение | 4 MiB | `frame.max_message_bytes` |
| батч | 32 KiB | `batch.max_bytes` |
| очередь отправки | 4096 | `batch.queue_capacity` |

### Батчинг

`sendLoop` копит сообщения и флашит, когда:

- накоплено `>= batchLimit()` (32 KiB), либо
- есть `pendingSends` (кто-то ждёт результата записи), либо
- истёк таймер `nextFlushDelay()`.

Таймер: `batch.window_ms` (5 ms) + `rand(jitter_ms)` (0..10 ms). В `Idle` -
100 ms, в `DeepIdle` - 250 ms. Батчинг не различает типы кадров: срочность
control-кадров решает мультиплексор, а не этому слою.

### Паддинг

Формула `PadLen`:

```
если MaxExtraBytes > 0:
    target = MinTotalBytes + rand(0..MaxExtraBytes)
    pad    = max(0, target - payloadLen)
иначе если SmallExtraBytes > 0:
    pad    = rand(0..SmallExtraBytes)
иначе 0
```

Дефолты: `min_total_bytes = 64`, `max_extra_bytes = 320`,
`small_extra_bytes = 32`. Итог: маленькие кадры (до ~383 B) выравниваются в
диапазон 64-383 B, крупные паддинга не получают.

## 4. Конверт

```json
{"type":"tick","ts":1735000000,"d":"<base64.RawStd(SWFT)>"}
```

`wrapDownlink` сериализует конверт и добивает его **пробелами** через
`PadPayload` (пробелы легальны для `JSON.parse`). `unwrapDownlink`:

1. срезает хвостовые пробелы;
2. требует, чтобы тело начиналось с `{`;
3. парсит JSON, берёт `d`, декодирует raw-std base64;
4. если что-то не сошлось - возвращает исходные байты без изменений
   (совместимость с пиром, говорящим в сыром framing'е).

## 5. Uplink

Симметричен downlink: `Send` -> батч -> `SWFT` -> `wrapDownlink` ->
`WriteMessage(TextMessage)`.

- очередь `sendQueueCap` (4096); `enqueueTimeout = 50 ms`;
- `writeTimeout = 10 s` на каждую запись;
- rate-limit `max_rate_kbps` (20480) / `burst_bytes` (65536), `waitBudget`
  режет на куски по burst.

**Протокольного ACK нет.** Страница его не шлёт, а надёжность обеспечивает
слой выше (`TUN1` + `SecurePipe`). `Send` ждёт `msg.done` только чтобы поймать
реальную ошибку записи; `ack_timeout_ms` как параметр удалён - он ничего не
ограничивал.

Переполнение очереди (`errSendQueueFull`) возвращается как явная
backpressure-ошибка, а не блокирует отправителя навсегда.

## 6. Handshake и маскировка

Один endpoint: `wss://<host>/ws/stream`. `buildStreamURL` **срезает всё от
`/ws/`** и возвращает `/ws/stream` - никаких query-параметров.

Диалер:

- subprotocol ровно один - `telemetry.v1` (`relay.AuthProtocols`);
- браузерные заголовки из `stealth.Session`;
- uTLS-профиль из `utls_profile`;
- `EnableCompression = true`.

### hello-кадр

Первый кадр клиента - text-JSON:

```json
{"type":"hello","room":"tunnel-1","token":"v1.<minute>.<nonce>.<mac>"}
```

- `maxHelloBytes = 1024`; `room` <= 128 байт, без `/`;
- токен: `v1.` + минута UTC + `.` + nonce (12 случайных байт hex) + `.` +
  `hex(HMAC-SHA256(password, room:minute:nonce))`;
- окно `authTokenWindowMinutes = 2` (в обе стороны), `maxAuthTokenLen = 160`.

Релей принимает также legacy-пути (токен в subprotocol, заголовок
`X-Room-Password`), но не `?password=`.

### Комната

`roomForUser(room, userID)`: без `user_id` - `room`; с ним -
`room + "-" + userID`. В multiuser-режиме каждый пользователь получает
изолированную комнату, то есть отдельную пару клиент-exit.

Комнату для subflow `multi` формирует профиль: он добавляет
`-m<parent>-<child>` в `FinalizeRoute`, поэтому клиентская ссылка и серверный
`route-*.json` получают один и тот же room.

## 7. Серверная половина (релей)

HTTP/WebSocket-сервер на входной ноде. Обслуживает единственный endpoint
`/ws/stream`, сводит клиента и exit в комнату и отдаёт сайт-заглушку всем
остальным.

### 7.1. Единственный endpoint

`GET /ws/stream` - общий вход и для страницы, и для туннеля.

- не-WS-запрос -> decoy-ответ;
- legacy `?room=` (при валидном токене/заголовке) -> сразу `serveTunnel`;
- иначе `serveStreamSession` - upgrade с subprotocol `telemetry.v1` и
  **немедленная отдача фида**.

`serveStreamSession` не ждёт hello перед тем, как начать писать: страница
получает первый тик без задержки, а пробер, который только слушает, видит
живое приложение.

### 7.2. Распознавание туннеля

`watchFirstFrame` читает кадры. Решение принимается один раз:

- **первый text-кадр**, который разбирается `ParseHello` и проходит
  `authorizeHello`, - это туннель;
- всё остальное - трафик страницы, читатель продолжает ждать.

`maxHelloBytes = 1024` на время решения. После hello `SetReadLimit` поднимается
до `frame.max_message_bytes`, `SetReadDeadline` снимается.

Передача сокета из фида в туннель - через `stopWriter`: писатель фида
доигрывает текущий кадр и завершается, сокет не закрывается. Кадр никогда не
разрезается между режимами.

Отдельного "400 ms ожидания hello" нет: не-hello пир просто остаётся на фиде и
читатель висит в `ReadMessage` до закрытия. Ошибки статуса нет - это и есть
маскировка.

### 7.3. Проверка hello

`VerifyAuthToken`:

- `room` непустой, <= 128 байт, без `/`;
- токен <= 160 байт, 4 части, префикс `v1`;
- минута `+/-authTokenWindowMinutes = 2` от текущей UTC;
- MAC = `hex(HMAC-SHA256(password, room:minute:nonce))`, сравнение
  `hmac.Equal`.

Принимаемые пути (legacy, по убыванию приоритета):

1. hello-кадр (основной);
2. токен в subprotocol (`v1....`);
3. заголовок `X-Room-Password` (constant-time, точная длина).

`?password=` не принимается никогда. Неверный или отсутствующий токен -> живой
фид: `HTTP 200` на upgrade, без ошибки и без закрытия.

### 7.4. Коммутация комнаты

`add`/`remove`/`broadcast` под одним мьютексом.

- комната - `map[*client]struct{}`, обычно два пира;
- `broadcast` отправляет кадр всем, кроме отправителя (`msgType` сохраняется -
  text остаётся text);
- комната удаляется, когда в ней не осталось клиентов.

Каждый клиент:

- очередь `clientQueueCap = 256`;
- `clientSendTimeout = 2 s` на постановку в очередь;
- не влезло -> `close()`. Реальный мёртвый пир отбрасывается, короткий burst -
  нет (успевает уложиться в таймаут).

### 7.5. Liveness

Периодических WS-ping нет, дедлайн комнаты обновляется реальным трафиком и
держит floor `90 s`. Обе стороны и обоснование - в разделе 8.

### 7.6. Фид до hello

Пока hello не пришёл, сокет отдаёт text-JSON тики того же вида, что потребляет
страница (схема полей обязана совпадать с клиентским JS):

```json
{"type":"tick","ts":1735000000,
 "tickers":{"<symbol>":{"price":1.0,"change24h":0.0}},
 "news":[{"time":"12:04","source":"...","title":"...","category":"..."}]}
```

Бизнес-логика фейкового сайта (набор инструментов, тексты новостей) здесь не
описывается: она живёт в коде сайта и генератора фида.

Механика подачи:

- `burst_frames` режет тик на partial update: набор полей делится между кадрами,
  метаданные идут только в первом;
- паддинг - `PadPayload` (хвостовые пробелы, легальные для
  `JSON.parse`), размер попадает в бакет профиля;
- каденция - `tick_interval_ms + rand(tick_jitter_ms)`, минимум 300 ms;
- лимит - `rate.*` через `rate.Limiter`, `decoyRateWait = 250 ms`;
- кадр обрезается до `frame.max_frame_bytes`;
- тип кадра - **text**: страница делает `JSON.parse(event.data)`, binary
  выглядел бы как blob в devtools.

### 7.7. Decoy-сайт

Обработчик для не-WS запросов:

- метод не `GET` -> `405`;
- путь из `HiddenPaths` (`/ws-shape.json`) -> тот же `404`, что любой
  несуществующий;
- файл в `decoy_dir` -> отдаётся; иначе SPA-fallback на `index.html`;
- нет `decoy_dir` -> встроенный минимальный HTML;
- `/api/*` или `Accept: application/json` -> `{"error":"not_found"}`.

Заголовки: `Content-Type` по расширению, `Cache-Control: public, max-age=300`,
`ETag` (`sha256[:8]`), `Last-Modified`, `X-Content-Type-Options: nosniff`;
`Server`/`X-Powered-By` снимаются; `If-None-Match`/`If-Modified-Since` -> `304`.
Тело ограничено 4 MiB, обход путей закрыт.

`/ws-shape.json` - не файл в каталоге и не публичный путь: профиль читается из
`decoy_dir` при старте и наружу не отдаётся. Caddy: у `sws` нет
`RelayAsset.HTTP`-гарда, блок уходит в catch-all
`reverse_proxy 127.0.0.1:<port>` со снятием `Via` и `X-Powered-By`; upstream -
loopback, потому что Caddy работает в host-сети.

### 7.8. Профиль на сервере

Релей читает `ws-shape.json` из `decoy_dir`, при отсутствии - вшитый профиль.
Источник виден через `ShapeSource()`, ошибка разбора - через `ShapeError()`.

Релей берёт из профиля: `frame.max_frame_bytes`/`max_message_bytes`,
`padding`, `pulse.read_idle_ms`, `decoy.*`, `rate.*`. Секция `lifecycle`
релею не нужна - ротацией владеет клиент.

### 7.9. Наблюдаемое поведение

| запрос | ответ |
| :--- | :--- |
| `GET /ws/stream` без upgrade | decoy-страница |
| upgrade без hello | живой JSON-фид, `200`, без ошибки |
| upgrade с валидным hello | туннель, фид останавливается |
| upgrade с битым/просроченным hello | живой JSON-фид |
| `GET /ws-shape.json` | `404` как у несуществующего пути |
| `GET /` | `index.html` из `decoys/sws` |
| не-GET | `405` |

## 8. Liveness (обе стороны)

Периодических WS-ping **нет ни на одной стороне**: страница их не шлёт, и
5-секундный пинг был бы отпечатком. deadline обновляется только реальным
трафиком.

`pingWait` (клиент) и `pongWaitDuration` (релей) берут **floor**
`netpolicy.QuietLinkFloor = 90 s`: профиль может поднять значение, но не
опустить. Иначе релей выкидывает здоровую комнату, которую `bond` держит
запаркованной с keepalive до 60 s в `DeepIdle`, а клиент рвёт трубу посреди
рукопожатия. Дедлайн релея = `max(pulse.read_idle_ms, 90 s)`, клиента -
`max(read_idle_ms, 3 x ping_interval, 90 s)`.

Внутренняя живость - `TUN1 FramePing`:

| состояние | PING | таймаут |
| :--- | :--- | :--- |
| Active | 5 s | 45 s |
| Idle | 30 s | 75 s |
| DeepIdle | 60 s | 150 s |

Подробно - `internal/multiplexing/README.md`.

## 9. Ротация и реконнект

Ротация сессии - 15-35 мин (`rotation_min_ms` / `rotation_max_ms`), жёсткий
предел `rotationMax + 2 x pingWait`.

Ротация выполняется **только когда транспорт quiescent**:

- нет активности mux (`rotate_idle_ms = 2000`),
- `pendingSends == 0`,
- `ActiveStreams == 0` и `QueuedBytes == 0`.

Иначе откладывается на `busyRotationRetry = 1 s`. Новая сессия сначала
диалится и проверяется, потом старая дренится
(`rotationDrainGrace = 100 ms`) - live-поток не разрезается, данные не
теряются и не дублируются.

Реконнект: `2000 ms -> 30000 ms`, x2 + jitter 0..25 %; успех дольше
`stableSessionLifetime = 15 s` сбрасывает серию. Ретраи сериализованы общим
`retry.Gate` (ключ `sws/<room>`), поэтому две трубы одного рантайма не долбят
блокированный edge одновременно.

Таймаут TLS-handshake - `netpolicy.HandshakeBackoff` (3 s, затем 12 s + jitter);
первые две попытки вне этого пути идут быстро (`FastRetryDelay = 300 ms`).

`NotifyNetworkChanged` отменяет in-flight dial, будит backoff, сбрасывает
`delay`, но **не рвёт живой сокет**, если кадры шли за последние
`netpolicy.RecentDataWindow = 10 s`. Дебаунс
`netpolicy.NetworkChangeMinGap = 2 s` схлопывает пачку `NetworkCallback`.

## 10. Профиль ws-shape.json

Единственный источник значений - `ws-shape.json` рядом с кодом (вшит).
Где какая граница:

| секция | кто владеет | что задаёт |
| :--- | :--- | :--- |
| `frame` | механика | header 12, версия, 16 KiB, 4 MiB |
| `batch` | механика | окно 5 ms, jitter 10, 32 KiB, очередь 4096 |
| `padding` | механика | 64 / 320 / 32 |
| `pulse` | механика | ping 5000, read_idle 15000, write 10000 |
| `lifecycle` | профиль | warmup, ротация, реконнект, rotate_idle |
| `decoy` | профиль | тики, burst, idle, размер uplink |
| `rate` | профиль | 20480 KB/s, burst 64 KiB |

`shape_*` advanced-поля маршрута переопределяют значения профиля. `pulse`
остаётся механикой, но `read_idle_ms` не может опустить floor ниже 90 s.

Удалены как мёртвые: `batch.ack_timeout_ms`, `pulse.ping_timeout_ms`
(и UI-поле `shape_ping_timeout_ms`) - их никто не читал.

## 11. Инварианты

Движок:

- `magic SWFT`, `ver 1`, заголовок 12 байт.
- Кадр <= 16 KiB, сообщение <= 4 MiB.
- Downlink и uplink всегда в text-JSON конверте; сырой `SWFT` принимается
  как совместимость, но не отправляется.
- Паддинг кадра - случайные байты; паддинг конверта - пробелы.
- Один endpoint `/ws/stream`, один subprotocol, ноль query.
- hello <= 1024 байт, токен живёт +/-2 мин.
- Периодических WS-ping нет; floor read-deadline = 90 s с обеих сторон.
- Ротация только в quiescence, make-before-break.
- `/ws-shape.json` публично недоступен.

Сервер (relay):

- `/ws/stream` - единственный вход; нет query-параметров у штатного клиента.
- Неверный hello не даёт ошибку статуса и не рвёт соединение.
- Комната = broadcast "всем кроме себя", тип кадра сохраняется.
- `pongWaitDuration >= 90 s`; профиль может поднять, не опустить.
- Очередь клиента 256, таймаут 2 s, затем drop.
- Фид - text-JSON со схемой сайта.
