# yandex - туннель через Яндекс Доску (движок board)

Туннель внутри публичной доски. Клиент и exit - два "участника" доски;
данные лежат в `_attributes_.value` объектов, которые доска и так синхронизирует
между всеми, кто на неё подписан. Снаружи - обычная сессия доски: Socket.IO
поверх WebSocket, guest-токен, drag, heartbeat.

Движок `board` - механика превращения доски в append-only байтовый канал.
Доска **не даёт** ни порядка, ни подтверждений: `waitAck=false`, доставка -
широковещательные события. Всё это восстанавливает `RSB2` (`ReliableSession`),
см. `internal/core/reliability/README.md`.

## 1. Звено в цепочке

```
SOCKS5/TUN -> TUN1 -> RSB2 (sequence, чанки, ACK, retransmit) -> SPV3
   -> base64 -> _attributes_.value -> Socket.IO -> WSS -> доска
   -> exit: то же в обратном порядке -> TUN1 -> поток
```

Доска здесь - только носитель. Она не знает, что в тексте объекта лежит
шифртекст; для неё это обычный объект с `value`.

## 2. Bootstrap и идентичность

1. `GET https://boards.yandex.ru/guest/?hash=<32hex>` -> страница с метаданными.
2. `POST /api` с `{"action":"request-guest-token","content":base64({name,hash})}`
   -> JWT в куке `token_<hash>`.
3. Из JWT берутся `u` (userHash) и `n` (display name).

Параметры device для `dashboard`-опций (`browser`, `browserVersion`, `os`,
экран `1920x1080`, `cookies: true`) выводятся из того же uTLS-UA, что и
TLS-отпечаток. Это обязательное требование проекта: десктопные профили,
экран `1920x1080`.

## 3. Протокол на проводе

- `wss://socket92.boards.yandex.ru/socket.io/?EIO=4&transport=websocket`,
  `Origin: https://boards.yandex.ru`.
- Engine.IO/Socket.IO framing написан вручную: `Event()` =
  `"4"+"2"+id+json`; ACK-пакеты разбираются.
- Handshake: engine.io `0{...}` -> `40` -> `420["im",{"operation":"subscribe",...}]`
  -> `dashboard` / `subscribe-slide-dashboard` (guest_mode, guest_role 1) ->
  `get-client-participant_numbers` -> два `"action":"in"` -> один `heartbeat`.
- Отправка: `{"action":"modify-objects","data":{objects,valueChanges:{id:false}},
  "participant":...}` с `waitAck=false`.
- Удаление: `{"action":"drop-objects","data":{objects}}`.
- Приём: события `dashboard`/`server-modify-objects`, свой `creatorHash`
  пропускается, `_attributes_.value` декодируется из base64.
- Read limit WS - 32 MiB. Запись - `boardWriteTimeout = 10 s`.

## 4. Объект доски

Схема строго оригинальная (её валидирует mock-доска в тестах, и живая доска
отклоняет отклонения):

```
_attributes_: id, value, style, vertex, type, path, stroke, strokeWidth,
              base_width, base_height, creatorHash, parent, index
mxGeometry:   x, y, width, height, as
Object:       x, y, as
hash:         objectID
```

`_attributes_` - ровно 13 ключей, `type: "dragline"`, `path: "m 0 0 l 1 1"`,
`vertex: "1"`. Ничего `shampoore_*` в объекте нет.

`objectID = uuid.NewSHA1(NameSpaceURL, "yandex-pipe:"+key)` - детерминированный
от ключа, поэтому повторная запись того же объекта перезаписывает его, а не
плодит дубль.

`value` - `base64.StdEncoding(RSB2-чанк)`. `maxValueSize = 15000` байт
(usable payload). Больше не влезает в объект доски.

## 5. Нарезка и отправка

`SendMessage` кодирует чанк в base64 и кладёт в `outboundBuf[objectID]`.
Флаш - batch `SendBatch = 32` объектов, очередь `QueueSize = 65536`,
`maxOutboundBatch = 8192` объектов в полёте.

Каденция флаша: `send_flush_ms = 100`; в `Idle` - `idleSendFlush = 1 s`, в
`DeepIdle` - `2 s`; +/-20 % jitter; `flushWake` (send/сеть/idle) будит
немедленно. Удаление - `DeleteBatch = 512`, `DeleteFlushMs = 2000`, в
`Idle`/`DeepIdle` - 10 s/30 s.

`WaitAck=false`: доска подтверждает только, что событие принято сокетом, не
что оно доставлено пиру. Поэтому подтверждения живут в `RSB2`.

## 6. Namespace и изоляция

`namespace` маршрута (`route-<id>` / `route-<parent>-<child>`) **не** попадает
ни в JSON доски, ни в `objectID`. Он входит в пароль `SecurePipe`:

```
pipePassword = password + "\x00" + namespace
```

Поэтому standalone-маршрут и subflow `multi` на одной доске криптографически
изолированы: их кадры не открываются чужим ключом, даже если оба пишут в одну
доску. `routeplan.pinRouteNamespace` гарантирует одинаковое значение в
клиентской ссылке и серверном `route-*.json`.

Пустой namespace - WARN, без соли (для legacy-конфигов).

## 7. Liveness и переподключение

- Board-heartbeat: 20 s, в `Idle`/`DeepIdle` - 60 s, +/-20 % jitter.
- Read deadline: `3 x heartbeat` = 60 s / 180 s (в `DeepIdle` heartbeat не
  пропускается).
- WS-реконнект: `1 s -> 30 s`.
- После реконнекта `BoardConnectionRestored` -> `ErrPipeReset`: `RSB2`
  трактует это как reset и восстанавливает поток.

## 8. Уборка объектов

`CleanupWorker` (только на exit):

- `Threshold = 30 s`, `ScanInterval = 5 s`, `BatchSize = 200` объектов,
  пауза 50 ms между пачками;
- удаляет `server-drop-objects` объекты, которые старше порога и не нужны
  живому каналу.

Без уборки доска росла бы неограниченно: каждый чанк - отдельный объект.

## 9. Что видит наблюдатель

- Обычный участник доски: WebSocket к `socket92.boards.yandex.ru`, guest-JWT,
  `dashboard`/`subscribe-slide-dashboard`, периодический heartbeat.
- На доске - dragline-объекты с `value`, которые выглядят как служебные
  элементы, а не как трафик.
- `value` - base64 шифртекста `SecurePipe`; без ключа пользователя не
  читается.
- Удаление старых объектов выглядит как обычная чистка доски.

Остаётся честный признак: характерная частота `modify-objects` при активном
трафике. Он не устраняется без потери канала.

## 10. Инварианты

- `_attributes_` - ровно 13 оригинальных ключей, никаких `shampoore_*`.
- `objectID = SHA1-namespace("yandex-pipe:"+key)` - детерминирован.
- `value <= 15000` байт, base64-std.
- `waitAck=false`; порядок и надёжность - только `RSB2`.
- `namespace` входит в пароль `SecurePipe`, но не в JSON доски и не в `objectID`.
- Heartbeat не пропускается в `DeepIdle`, read deadline = `3x`.
- Уборка старше 30 s работает только на exit.
