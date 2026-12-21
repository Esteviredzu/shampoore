# engine/meet - конференц-медиа (движок meet)

Туннель внутри видеоконференции. Участник выглядит как обычный браузер,
подключившийся к звонку: signalling по WebSocket, DTLS/SRTP, один sendonly
VP8-видеотрек. Внутри VP8-кадра лежит KCP-сегмент, внутри KCP - `SPV2`-кадр,
внутри - `TUN1`.

Движок общий для двух профилей: `yandex_telemost_raw` и
`yandex_telemost_squares`. Различаются они только `Carrier` (как байты
превращаются в картинку VP8), `KCPDefaults` и `Mux`; сигнализация, KCP-обёртка,
телеметрия и серверный `SingleSessionServer` - здесь.

```
SOCKS5/TUN -> TUN1 -> SPV2 -> KCP -> Carrier (VP8) -> RTP -> DTLS/SRTP
   -> медиасервер Telemost -> exit: DTLS -> VP8 -> KCP -> SPV2 -> TUN1
```

## 1. Звено в цепочке

```
клиент -- WS signalling --> Telemost signaling
       -- DTLS/SRTP -----> медиасервер --> exit
```

Медиасервер пересылает VP8 между участниками и не видит открытый текст:
`SecurePipe` внутри KCP. KCP нужен потому, что VP8-канал теряет и
переупорядочивает кадры, а TCP-поток пользователя этого не прощает.

## 2. Signalling

1. `GET` страницы конференции.
2. `GET https://cloud-api.yandex.ru/telemost_front/v2/telemost/conferences/<link>/connection?next_gen_media_platform_allowed=true&display_name=...&waiting_room_supported=true`
   с `Client-Instance-Id`, `X-Telemost-Client-Version=213.7.0`, `idempotency-key`.
   Ответ ограничен `maxBootstrapResponseBytes = 4 MiB` (защита от
   сверхбольшого JSON; ошибки не раскрывают тело/credentials).
3. Из ответа берутся peer/room/session id, credentials, `media_server_url`,
   ICE-серверы.
4. WS к `media_server_url` через uTLS `WebSocketALPN`,
   `Origin`/`Referer: telemost.yandex.ru`.

Сообщения - JSON `{uid, hello | publisherSdpOffer | publisherSdpAnswer |
subscriberSdpOffer | webrtcIceCandidate | ping | ack}`.

`hello`:

```
role: "SPEAKER"; sendAudio: false; sendVideo: !UseSharing; sendSharing: UseSharing;
capabilitiesOffer: ...; sdkInfo: {implementation: "browser", version: "5.28.0"}
```

`uid` в каждом сообщении - случайный UUID.

## 3. SDP и трек

- Offer собирается `pc.CreateOffer`, затем правится до Chrome-формы: только
  VP8, реалистичные `mid`/`kind`/`label`.
- `trackID = "video-"+UUID` (или `"screen-"+UUID` для sharing), `streamID` -
  отдельный UUID. Никаких `shampoore-`.
- `sendAudio: false` - микрофона нет, чтобы не публиковать лишний трек.
- WS-ping: 10 s; в `Idle` - 30 s; в `DeepDeep` - 60 s; jitter до 8 s.
  Write 10 s, handshake 15 s, `disconnectGrace = 5 s`.

## 4. Carrier

`Carrier` - единственный seam между движком и профилем:

```go
type Carrier func(media channel.MediaChannel, logger logging.ContextLogger) (transport.Pipe, error)
```

`MediaChannel` умеет `WriteRawVP8(data []byte) error` и `Receive(ctx) ([]byte, error)`.
Всё, что ниже, профиль-специфично:

| профиль | Carrier | `maxMessage` | MTU | window |
| :--- | :--- | :--- | :--- | :--- |
| `raw` | pseudo-VP8: 10 B фейковый P-заголовок + 8 B (len + CRC32) + записи | ~8980 | 1200 | 128 |
| `squares` | реальный VP8-энкодер над пиксельной сеткой | ~4791 | 390 | 256 |

Оба пишут через `WriteSample` с `writeSampleTimeout = 5 s`; ошибка/таймаут
рапортится в `Tunnel.Errors()`, провайдер пересоздаёт сессию (закрытие старого
PC разблокирует зависшую writer-горутину и освобождает `writeMu`).

## 5. KCP

`kcp.NewSession(carrier, ...)`:

- `conv = kcp_conv` из профиля, иначе `crc32(conferenceLink|namespace)` (0->1) -
  два туннеля на одной ссылке не смешиваются;
- `MTU` клампится `min(carrier.MaxMessageSize()-24, 1200)`;
- `NoDelay 1`, `Interval 5`, `Resend 2`, `NC true` у обоих профилей;
- `Update()` каждые 10 ms;
- выход KCP режется на `MaxMessageSize` и ставится в очередь (4096 чанков /
  8 MiB); переполнение отбрасывается - KCP перепошлёт;
- `SPV2` (SecurePipe) - **внутри** KCP.

`FECPipe` (Reed-Solomon) может стоять между KCP и SecurePipe, но у обоих
профилей `fec_enabled = false`.

## 6. Восстановление

`Pipe.supervise`:

- триггеры: `sess.lost` (ping-fail), PC не двигается дольше
  `disconnectGrace = 5 s`, ошибка `Tunnel.Errors()`;
- закрывает signalling, инвалидирует туннель, пере-bootstrap с ретраем
  `1 s -> 30 s`, `Rebind` того же туннеля;
- затем `fireTransportReset()` -> `KCP.Reset()` с cooldown 2 s.

`KCP.Reset()` сбрасывает состояние ARQ; пользовательские потоки переоткрываются
через новый mux. Publish-wait 45 s, subscribe-wait 30 s - медиасервер
отвечает не мгновенно.

## 7. Что видит наблюдатель

- Обычный участник Telemost: WS-JSON сигнализация, DTLS/SRTP к медиасерверам,
  один sendonly VP8-трек, периодический ping.
- `raw`: видео выглядит как статичная тёмная картинка с периодическими
  keyframe'ами (128x128).
- `squares`: видео - анимированная сетка квадратов 1920x1280 с реалистичным
  битрейтом.
- Payload - шифртекст `SecurePipe`; вне VP8-потока артефактов туннеля нет.

Остаётся честный признак: `sdk=go&os=linux` в части запросов API и то, что
"браузер" не отдаёт микрофон и не двигает курсор - характерный, но не
криптографический признак.

## 8. Профили

`yandex_telemost_raw` и `yandex_telemost_squares` - тонкие обёртки: их
`register.go` задаёт только `Carrier` + `KCPDefaults` + `Mux.FlushThreshold`.
Сигнализация, KCP-обёртка, телеметрия и серверный `SingleSessionServer` - в
движке. Подробности профилей - в их README.

## 9. Инварианты

- `conference_link|namespace` даёт `conv`; 0 заменяется на 1.
- `MTU <= min(carrier.MaxMessageSize()-24, 1200)`.
- `SecurePipe` внутри KCP, не снаружи.
- `FECPipe` по умолчанию выключен.
- Зависший `WriteSample` не блокирует следующие записи дольше 5 s; ошибка
  видна в `Tunnel.Errors()`.
- Любой `Reset` идёт с cooldown 2 s.
- Bootstrap <= 4 MiB.
