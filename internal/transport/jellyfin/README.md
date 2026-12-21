# jellyfin - профиль Jellyfin Web (движок shttps)

Профиль под Jellyfin Web поверх движка `shttps` (`httpstream`). Задача профиля -
чтобы сессия туннеля не отличалась от просмотра фильма в браузере: открылась
страница, запросились метаданные, тянется видео кусками через `Range`, идут
отчёты о прогрессе.

Формат кадра, `seq`/`ack`, курсор, replay-кольцо, reorder/NACK и холодный
старт - это движок, см. `internal/transport/engine/shttps/README.md`. Здесь только
то, что отличает Jellyfin от другого профиля на том же движке.

```
jellyfin/profile.go    MimicProfile: пути, заголовки, Range, паддинги
jellyfin/register.go   mimic.Spec: дескриптор, relay-шаблон, брокер
jellyfin/fallback.go   стабы и проксирование на реальный Jellyfin
```

## 1. Звено в цепочке

```
клиент -> Caddy -> jellyfin-broker:8097 -> exit
```

`jellyfin-broker` - sidecar-демон на relay-ноде. Он играет роль Jellyfin для
клиента (отдаёт downlink, принимает POST'ы) и одновременно является клиентом
для exit, сводя пару по namespace. Медиасервер (`jellyfin:8096`) доступен
только как upstream для fallback-ветки.

`RelayPortSpan = 2`, `RelaySignalPortIndex = 1`: брокер занимает слот 1,
медиасервер - слот 0. `SupportsDecoy = false`: у профиля свой fallback, а не
вшитый сайт.

## 2. Как выглядит сессия на проводе

Профиль снят с реальной сессии Firefox -> Caddy -> Jellyfin/Kestrel, HTTP/2.

Стартовая фаза (decoy-запросы, повторяющие поведение плеера):

| t | запрос | статус | тело |
| :--- | :--- | :--- | :--- |
| 0 ms | `GET /Users/{user}/Items/{item}` | 200 | ~2.5 KB |
| 70 ms | `GET /Users/{user}/Items/{item}/Intros` | 200 | ~330 B |
| 120 ms | `GET /System/Endpoint` | 200 | ~320 B |
| 170 ms | `POST /Items/{item}/PlaybackInfo` | 200 | req ~4.5 KB / res ~1.4 KB |
| 200 ms | `GET /Videos/{item}/stream.mp4?Static=true...` | 206 | Range |
| ~1 s | `POST /Sessions/Playing` | 204 | ~620 B |
| каждые 10 s | `POST /Sessions/Playing/Progress` | 204 | ~555-565 B |
| каждые 60 s | `GET /SyncPlay/List` | 200 | ~290 B |

Первые четыре запроса - `Once`-decoy: проигрываются один раз на сессию и не
повторяются после смены сети или выхода из `DeepIdle`.

Стрим - `server -> client`, bounded Range:

| тип куска | размер | вес |
| :--- | :--- | :--- |
| мелкий refill | 40-48 KiB | 5 |
| крупный буфер | 900-1200 KiB | 3 |
| "докачка" | 8-16 MiB | 1 |

Пауза между кусками - 3-40 ms. Синтетический размер файла - 1.4-2.6 GiB
(`mediaSizeMin/Max`), детерминированно от `sessionID + path`, чтобы `Content-Range`
не светил круглое число.

Прогресс - `client -> server`, `POST` с JSON:

```json
{"VolumeLevel":100,"IsMuted":false,"IsPaused":false,"RepeatMode":"RepeatNone",
 "ShuffleMode":"Sorted","MaxStreamingBitrate":140000000,
 "PositionTicks":124500000,"PlaybackStartTimeTicks":17955127284230000,
 "PlayMethod":"DirectPlay","PlaySessionId":"<base64 кадра>"}
```

## 3. Идентичности

Три значения стабильны на сессию и подставляются плейсхолдерами:

| плейсхолдер | что это | формат |
| :--- | :--- | :--- |
| `{item}` | идентификатор медиаэлемента | 32 hex |
| `{device}` | идентификатор устройства | 32 hex |
| `{tag}` | `Tag` медиаисточника | 32 hex |
| `{user}` | идентификатор пользователя | - |
| `{browser}` | имя браузера из uTLS-профиля | Chrome/Firefox/Safari/Edge |

`{browser}` раскрывается из `utls_profile` и попадает **и** в `Device`, **и** в
`User-Agent`: заголовок и TLS-отпечаток обязаны описывать один браузер.

Заголовок клиента:

```
Authorization: MediaBrowser Client="Jellyfin%20Web", Device="<browser>",
               DeviceId="<device>", Version="12.4.0", Token="<jwt>"
```

Токен - фальшивый JWT: литерал заголовка + `base64.RawURL(payload)` + **hex**
HMAC-SHA256. TTL 5 мин, leeway 90 s. Exit принимает legacy `X-Emby-Token` как
fallback.

## 4. Параметры downlink

Только то, что задаёт профиль:

| параметр | значение | зачем |
| :--- | :--- | :--- |
| `CursorPlacement` | `none` | в URL Jellyfin ровно `Static/mediaSourceId/deviceId/Tag`; курсор не должен протекать в query |
| `MaxStreamDuration` | 36 min | длина одного запроса фильма |
| `MaxStreamBytes` | 288 MiB | бюджет ответа |
| `DownlinkReplayBytes` | 16 MiB | запас на паузу плеера |
| `AckInterval` | 500 ms | плеер подтверждает реже, чем браузер страницы |
| `StreamContentType` | `video/mp4` | как у настоящего потока |
| `StreamCacheControl` | `no-cache` | - |
| `ForceHeaders` | `Server: Kestrel` | exit отвечает как встроенный сервер Jellyfin |
| `MaxMediaRateBps` | 0 | без искусственного лимита |
| `Padding` | 64-512 B | кадровый хвост |
| `RangeChunks/RangeTotal/RangeGap` | см. выше | план кусков |

`CursorPlacement = none` означает, что курсор живёт только в `ack` кадра;
exit продолжает с `ackedCursor`. Это не "курсор 0": отсутствие параметра
отличается от явного нуля.

## 5. Параметры uplink

| параметр | значение | зачем |
| :--- | :--- | :--- |
| `UplinkResponse` | `204 No Content` | реальный Jellyfin отвечает 204 на прогресс |
| `UplinkPadMin/Max` | 96-900 B | тело POST ~450-1500 B, а не размер медиа-чанка |
| `MaxPlausibleUplinkBody` | 6 KiB | верхняя граница одного POST |
| `MaxUplinkInflight` | 2 | пара прогрессов в полёте |
| `UplinkPipelining` | `true` | `Send` не ждёт ACK каждого POST |
| `ReorderTimeout` | 16 s | окно дырки в `seq` на exit |
| `UplinkAttemptTimeout` | 4 s | бюджет одной попытки |
| `NackHeader` | `X-Request-Missing` | exit сообщает первый пропущенный `seq` |

Соотношение 4 s / 16 s выбрано намеренно: попытка обязана завершиться сильно
раньше конца окна, чтобы ретрансмит успел доехать. `Normalize` дополнительно
не даст поставить `UplinkAttemptTimeout >= ReorderTimeout/2`.

С `UplinkPipelining` потерянный POST закрывается за один RTT: exit пишет
`Missing()` в `X-Request-Missing`, клиент перепостит кадр под исходным `seq`,
не дожидаясь 16-секундного окна и не рвя сессию.

## 6. Без токена

Запрос без валидного токена попадает в `fallbackHandler` профиля:

1. `PatternStubHandler` - точные ответы на известные пути:
   - `/System/Info/Public`, `/System/Endpoint`, `/SyncPlay/List`;
   - `/`, `/web`, `/web/index.html` - HTML-заглушка;
   - `GET /Users/*/Items/*` - метаданные элемента (~2.5 KB);
   - `GET /Users/*/Items/*/Intros` - пустой список;
   - `POST /Items/*/PlaybackInfo` - `MediaSources` с `DirectStreamUrl`.
2. Иначе `ProxyHandler` на реальный Jellyfin, если он настроен.

Стабы подобраны по размеру: слишком маленькое или слишком большое тело -
первое, что замечает активный пробер.

Прокси ограничен `maxDecoyUpstreamBytes = 64 KiB`: принудительный `Range` не
вытянет фильм через relay. `Content-Length` снимается, тело режется
`io.LimitReader`.

## 7. Relay-топология

| параметр | значение |
| :--- | :--- |
| `RelayUpstream` | `jellyfin-broker:8097` |
| `RelayUpstreamPattern` | `%s-broker:8097` |
| `RelayPortSpan` | 2 |
| `RelaySignalPortIndex` | 1 |
| `SidecarUpstream` | `http://%s:8096` |
| `DefaultUpstreamURL` | `http://jellyfin:8096` |

Инвариант loopback-публикации: Caddy работает в host-сети и диалает
`127.0.0.1:<опубликованный порт>`. Значит, сервис в bridge-контейнере обязан
слушать `0.0.0.0`, а не `127.0.0.1` - иначе Docker не форвардит порт и Caddy
отвечает `502`. `jellyfin-broker` слушает `:8097` и диалает медиасервер по
имени сервиса (`http://<service>:8096`), а не по loopback.

## 8. Что профиль не скрывает

- Заголовок `Authorization` содержит `Token="..."` - это нормальный Jellyfin,
  но токен синтетический; сервер Jellyfin его не проверит.
- `Server: Kestrel` ставится принудительно; если upstream - не Kestrel,
  несоответствие заметно только при сравнении с реальным сервером.
- Прокси-fallback режет тело на 64 KiB: пробер, тянущий фильм без токена,
  получит ровно 64 KiB и оборванный `Content-Range`.
- `sdk=go&os=linux` в query - не меняется без форка SDK (общая оговорка для
  всех `shttps`-профилей).

## 9. Инварианты

- `{item}`/`{device}`/`{tag}` стабильны на сессию, 32 hex.
- `{browser}` одинаков в `Device` и `User-Agent`.
- `CursorPlacement = none`: в URL нет ровно ничего, кроме
  `Static/mediaSourceId/deviceId/Tag`.
- `UplinkAttemptTimeout < ReorderTimeout/2` (4 s < 8 s).
- `NackHeader != AckHeader`.
- Fallback не выдаёт больше 64 KiB upstream-тела.
- `Once`-decoy не повторяется после смены сети.
