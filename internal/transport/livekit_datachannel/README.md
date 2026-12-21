# livekit_datachannel - WebRTC-звонок (движок rtc)

Туннель внутри WebRTC-комнаты LiveKit. Клиент и exit сидят в одной комнате и
обмениваются байтами через DataChannel. Снаружи - обычный созвон: ICE, DTLS,
SRTP, медиа-трек.

**Собственного протокола доставки у этого транспорта нет.** Надёжность,
порядок и границы сообщений даёт SCTP; обёртка над ним - `_reliable`
DataChannel LiveKit. Всё, что добавляет транспорт: адресация пира, очередь
публикации, presence-маркер и `SecurePipe` сверху. Это надо держать в голове
при чтении файла: байтового формата кадра здесь не будет.

## 1. Звено в цепочке

```
SOCKS5/TUN -> TUN1 -> SPV2 (SecurePipe) -> DataChannel-сообщение (<=12 KB)
   -> SCTP -> DTLS -> ICE -> TURN/TLS :5349 -> LiveKit SFU -> exit
```

Клиент и exit - два участника комнаты. SFU пересылает DataChannel между ними и
не видит открытый текст: DTLS защищает от SFU, SPV3 - от других участников
комнаты.

Медиа (`Opus`-трек, `m=audio`) идёт рядом с туннелем: он нужен, чтобы участник
выглядел как браузер, а не как headless-клиент с одним DataChannel.

## 2. Путь байта

```
поток -> TUN1 DATA -> SPV2-кадр (заголовок 30 B + ciphertext + tag)
  -> outbound-очередь (1024 / 4 MiB) -> publishWorker (единственный)
  -> DataChannel topic=<data_topic> -> SCTP -> DTLS -> ICE -> SFU
  -> exit: PushIncoming -> recvCh (1024) -> SPV2 -> TUN1 -> поток
```

Ключевая деталь: `SendMessage` **не вызывает SDK**. Кадр кладётся в очередь и
возвращается сразу; публикацией занимается ровно одна горутина `publishWorker`.
Причина практическая: `PublishDataPacket` при первом вызове проводит целое
connect-окно внутри `ensurePublisherConnected`, а у мультиплексора на HELLO
есть только 5 s. Два параллельных первых publish вдобавок гоняли ленивую
инициализацию publisher-PC - один падал с
`could not ensure publisher connected`.

## 3. Нарезка и формат

- `maxPacketSize = 12_000` - потолок одного DataChannel-сообщения, ниже
  16 KiB-границы SCTP. Больше - ошибка `livekit: message exceeds max packet
  size`; режет `TUN1`/`SecurePipe`, не этот слой.
- Сообщение SCTP доставляется целиком: границы сообщений сохраняются,
  склеивать/резать поток не нужно.
- Своего заголовка нет: payload - это SPV2-кадр как есть.
- `data_topic` (по умолчанию `chat`) - топик публикации; приёмник фильтрует
  по нему. DataChannel `_reliable` - ordered + reliable.

## 4. Backpressure

Две очереди, обе с байтовыми лимитами:

| очередь | ёмкость | поведение при переполнении |
| :--- | :--- | :--- |
| `outbound` (клиент -> провод) | 1024 элемента / 4 MiB | писатель паркуется на `outboundWake`, затем `SignalReset` |
| `recvCh` (провод -> потребитель) | 1024 элемента | `pushWithBackpressure` опрашивает 10 ms до 5 s, затем reset |

`recvCh` - это осознанный компромисс: глубина очереди = latency/memory, а не
предел безопасности. При переполнении pion read-loop **притормаживается**,
SCTP flow control тормозит отправителя, и поток в несколько МБ не рвётся на
первых сотнях КБ. Reset - только если потребитель реально стоит весь
5-секундный grace.

`outboundBytes` - живой gauge, уменьшается при каждом взятом item. Без этого
бюджет утекал и после ~4 MiB трафика все писатели парковались навсегда
("работает две минуты и умирает").

## 5. Восстановление и ретраи

Уровень ниже (SCTP) гарантирует доставку, пока жива пара. Проблемы начинаются,
когда рвётся комната или меняется пир.

### Меняется серверный пир

`Pipe.SetPeerResetHandler` + `firePeerReset` вызываются из
`OnParticipantConnected`/`OnParticipantDisconnected` (после `PeerJoined`/
`PeerLeft`). `PeerLeft` и коллбэк join делают `DrainOutbound()`: кадры,
адресованные старому пиру, выбрасываются вместе с корректировкой байтового
бюджета. Иначе они улетели бы новому серверу, и он ответил бы
`secure-pipe: user handshake is required`.

`livekit_datachannel.buildClient` подписывает этот хук на
`SecurePipe.ResetSessionIfHandshaken()`: новая соль, новый SPV3-prelude.

### Реконнект комнаты с тем же пиром

`Provider.afterReconnect` при совпадающем `server-*` только переставляет
baseline liveness (`ResetLiveness`) и логирует. Сессию не перезапускает:
datachannel и publisher-PC переживают signalling-реконнект, ни один кадр не
теряется. Раньше здесь висел `SignalReset("room reconnected")`, и любой
кратковременный реконнект рвал все TCP-потоки пользователя.

### Публикация

`publishWorker` - единственный вызов `publishFunc` в процессе.

- `publishTimeout = 35 s` (`connectTimeout + 5 s`), `publishRetryWindow =
  2xpublishTimeout + 10 s`.
- Ретраятся только транзиентные ошибки (`ensure publisher connected`,
  `datachannel not found`, `could not connect after`) с экспонентой
  `250 ms -> 5 s` + jitter.
- Свой таймаут не ретраится: SDK мог доставить кадр позже, повтор дал бы
  дубль в упорядоченном потоке.
- Перманентный провал кадра не глотается: `reportPublishError` +
  `SignalReset(ErrTransportReset)`, иначе упорядоченный поток `SecurePipe`
  разъедется.
- Бюджет выбирается по `GetRemoteID()`: известный пир -> полный
  `publishRetryWindow`; комната без известного пира -> `noPeerPublishBudget = 5 s`.

Keepalive идёт через ту же очередь item'ом `heartbeat: true`, но с отдельным
`heartbeatPublishTimeout = 5 s`: зависший keepalive не должен держать
единственный publish-воркер 35 секунд впереди реального трафика.

### Комната

- `connectTimeout = 30 s` уходит в `signalling.ConnectParams.ConnectTimeout`
  через `lksdk.WithConnectTimeout`; внешний `joinTimeout = connectTimeout +
  10 s` строго больше, чтобы наш контекст не отменил join первым.
- `connectLoop` ретраит `0.5 s -> reconnectMaxDelay = 15 s`.
- Join'ы сериализованы общим `retry.Gate` (ключ `livekit/<room>`): два
  провайдера одного рантайма не дёргают `/rtc/validate` одновременно.

## 6. Handshake и маскировка

### JWT

Клиент сам минтит JWT на комнату из `livekit_api_key`/`livekit_api_secret`.
Похода на сервер за токеном нет. TTL - `token_ttl_seconds` (по умолчанию 2 h).

### Сигнализация

`GET https://<signal_url>/rtc?version=...&protocol=...` с
`Authorization: Bearer <JWT>` -> `101 Switching Protocols` -> `JoinResponse`
(`iceServers`, `participant`, `room`).

SDK жёстко берёт `websocket.DefaultDialer`, поэтому провайдер на время жизни
подменяет его на диарер с
`NetDialTLSContext = utlsdial.DialContextFP(... WebSocketALPN ...)` и оборачивает
соединение в `stealth.NewBrowserConn`: `User-Agent`, `Accept-Language`,
`Sec-Fetch-*`, `Sec-CH-UA*`, `Origin`/`Referer` из `Host`, браузерный порядок
заголовков. `Authorization` остаётся токеном.

Остаётся один честный признак - `sdk=go&os=linux` в join-query, без патча SDK
его не убрать.

### ICE - только relay

`ICETransportPolicyRelay` всегда. host/srflx не собираются.

Причина: при `All` pion открывает host/srflx-сокеты сам, вне
`VpnService.protect`; на Android с поднятым tun0 они уходят обратно в туннель,
и после `livekit: reconnected` получается
`could not ensure publisher connected`. Relay-only не оставляет host/srflx
вообще, а TURN/TCP и TURNS идут защищённым диалектом
(`lksdk.WithICEProxyDialer(netdial.NewProtectedDialer())`).

После join `roomAdvertisesTURN` проверяет `ICEservers`: если SFU не рекламирует
`turn:`/`turns:`, провайдер логирует WARN, рвёт комнату и возвращает
`livekit: relay-only media requires a TURN server`. Деградации в `All` нет
намеренно.

### TURN/TLS

LiveKit 1.13 в signalling отдаёт `turns:<host>:443` независимо от
`turn.tls_port`, а 443 - это Caddy. `turndial.go` подменяет порт на
`turnTLSPort = 5349` (если порт уже задан явно - не трогает), и форсит `tcp4`:
домен без AAAA иначе даёт `dial tcp6: lookup <host>: no such host`.

Сертификат TURN - настоящий ACME от Caddy, проверяется системными корнями;
самоподписанный pion отвергает.

### Opus-трек

`audio_track` (по умолчанию `true`) публикует `lksdk.NewLocalSampleTrack`
(Opus, 48 кГц, стерео) с реальной `m=audio`-секцией в SDP и кадром тишины
каждые 20 ms. Без него участник выглядит как headless-клиент.

### Комната и комнаты пользователей

`room` по умолчанию `room-1`; `room_prefix` - для multiuser:
`RoomForUser(room_prefix, userID)` даёт `<prefix>-<userID>`, отдельная комната
на пользователя.

## 7. Presence

`heartbeatPayload = {"t":"presence"}` - непрозрачный presence-пинг без магии
`LKHB` (legacy-префикс всё ещё отбрасывается на приёме).

Гейт `heartbeatReady()`: peer присутствует **и** по одному реальному кадру в
каждую сторону (`dataSent > 0 && dataRecv > 0`; keepalive не считается). Это
доказательство, что оба `SecurePipe` закончили user-handshake. Без гейта
keepalive уходил на datachannel, принимался как user-handshake байты и валил
сессию с `secure-pipe: user handshake is required`.

Каденция: 3 s в Active, 30 s в Idle, 60 s в DeepIdle. `heartbeatDue` требует,
чтобы с последнего **данного** кадра прошёл целый интервал - keepalive не
сдвигает `lastSentNs`, поэтому ритм не сбивается.

На приёме `LKHB`/presence отбрасывается **до** бухгалтерии пира: не пинит
remote, не тратит one-shot `adoptFirst`.

## 8. Пир

`PeerJoined` пинит первого remote и не перезаписывает его при втором
участнике. `adoptFirst` - одноразовый флаг: первый входящий payload пинит
отправителя, дальше он снимается.

Адресация: `WithDataPublishDestination` ставится только при
`peerPresent && remoteID != ""`, иначе publish идёт broadcast - получатель всё
равно фильтрует по topic/identity.

`connect()` вызывает `pipe.PeerLeft()` + `SetAdoptFirstPacket(true)` при
**каждом** успешном коннекте (включая `reused`): exit после реконнекта
регистрируется под новым `server-<id>`, и старый `remoteID` отправлял бы кадры
участнику, которого уже нет.

## 9. Что видит наблюдатель

- Обычный WebRTC-участник: DTLS/SRTP к медиасерверам, одна sendonly VP8
  video-секция и (по умолчанию) микрофон, ICE/TURN-обмен, периодический
  signalling-ping.
- На домене - сайт-заглушка `decoys/livekit` (портал видеозвонков). Caddy
  проксирует только `/rtc`, `/rtc/*`, `/twirp/*`, отдаёт `404` на
  `/rtc/validate`, снимает `Server`/`X-Powered-By` и подменяет
  `CF-Connecting-IP`/`X-Real-IP` на реальный peer.
- Payload - шифртекст `SecurePipe`; снаружи виден только VP8/SCTP-трафик.

## 10. Инварианты

- Сообщение <= 12 000 байт.
- Публикует ровно одна горутина (`publishWorker`).
- `SendMessage` не блокируется на bootstrap publisher-PC.
- Очереди ограничены по байтам, переполнение - backpressure, затем reset.
- ICE всегда relay-only; без TURN комната не открывается.
- TURNS-порт, рекламируемый как 443, диалится как 5349 по tcp4.
- keepalive не отправляется до одного реального кадра в обе стороны.
- Смена пира очищает outbound и сбрасывает `SecurePipe`.
- Реконнект к тому же пиру сессию не рвёт.
