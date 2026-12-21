# engine/shttps - движок HTTPS-мимикрии (HST1)

Туннель внутри пары обычных HTTP-запросов: один долгий downlink и серия
uplink-POST'ов. Снаружи - браузер, который тянет медиа кусками через `Range` и
шлёт отчёты о прогрессе. Внутри HTTP байты обёрнуты в кадры `HST1`, чтобы
переживать обрывы, переупорядочивание и смену сети.

Движок отвечает за механику: framing, Range-план, reorder/NACK, cold start,
backpressure. Про конкретный сайт он не знает ничего - пути, заголовки,
тайминги и identity задаёт `MimicProfile` транспорта.

```
engine/shttps/
|-- shttps.go          регистрация движка (EngineDescriptor)
|-- httpstream/        кадры HST1, клиент, сервер, pair-kroker, MimicProfile
`-- mimic/             host для HTTPS-профилей: descriptor, relay, sidecar, broker
```

Слои внутри движка:

- `httpstream` - сама механика пары запросов. Ничего не знает про профили.
- `mimic` - типовой host: собирает `app.Descriptor`, link codec, relay asset,
  sidecar и multiuser из одного `mimic.Spec`. Один HTTPS-профиль - это один
  `Spec` и `MimicProfile`, без правок движка.

## 1. Звено в цепочке

```
SOCKS5/TUN -> TUN1 (mux) -> SPV2 (SecurePipe) -> HST1 -> HTTP/1.1|h2 -> TLS
   -> Caddy -> httpstream-server / pair-broker -> exit
```

Движок **не** шифрует (это `SecurePipe` выше), **не** решает, какой сайт
изображать (это профиль), и **не** хранит пользователей (это
`muserserver`/`mimic.MultiServer`).

Три роли одной реализации:

| роль | что делает |
| :--- | :--- |
| клиент | шлёт downlink-GET, аплоадит POST'ы, ведёт курсор |
| одиночный сервер | принимает одного клиента напрямую |
| pair-broker | сводит клиента и exit по одному namespace, играет протокол обеих сторон |

## 2. Путь байта

Downlink (сервер -> клиент):

```
поток пользователя -> TUN1 DATA -> SPV2 -> HST1 DATA -> тело HTTP-ответа
  -> TLS -> Caddy -> клиент -> HST1 decode -> SPV2 -> TUN1 -> поток
```

Uplink (клиент -> сервер) - то же в обратную сторону, но тело POST, а не ответа.

Почему не запрос-ответ: один HTTP-запрос = один RTT, а постинг каждого кадра
упирал бы скорость в пинг и выглядел бы как бот. Одно HTTP/2-соединение
мультиплексирует долгий GET и пачку POST'ов; на HTTP/1.1 uplink использует
второй сокет (поэтому после прогрева число соединений не ограничивается).

## 3. Кадр HST1

Заголовок 52 байта, big-endian:

```
 0    4   5     6    8     12      20      28      32      36          52
 +----+---+-----+----+-----+-------+-------+-------+-------+-----------+
 |HST1|ver|kind |rsv |epoch|  seq  |  ack  |payload|padLen | sessionID |
 | 4B |1B | 1B  |2B  | u32 |  u64  |  u64  | len32 | u32   |   16 B    |
 +----+---+-----+----+-----+-------+-------+-------+-------+-----------+
```

- `magic` = `HST1` по умолчанию; профиль может подменить (`WireMagic`,
  ровно 4 печатных ASCII) - чтобы DPI, декодирующий base64 тела, не находил
  литерал проекта. Безопасность от этого не зависит: тело уже зашифровано
  `SecurePipe`.
- `ver` = 1.
- `kind`: `1 DATA`, `2 KEEPALIVE`, `4 CLOSE`, `8 EPOCH_RESET`.
- `epoch` - эпоха downlink; меняется при сбросе счётчиков.
- `seq` - номер DATA-кадра с единицы.
- `ack` - последний принятый курсор downlink. **Отдельного ACK-кадра нет:**
  `ack` едет в каждом исходящем кадре.
- `payloadLen` / `padLen` - длины тела и хвоста.
- `sessionID` - 16 байт, идентификатор сессии; чужой `sessionID` - фатально.

Тело DATA - повтор `len u32 || сообщение`, затем случайный паддинг
(`fillRandom`). Контрольной суммы в кадре нет: целостность даёт AEAD
`SecurePipe`; кадр только размечает поток.

Лимиты:

- `frameHeaderSize = 52`;
- клиентский `maxWireFrame = 52 + MaxUplinkBatchBytes + 4096 + Padding.MaxPad +
  последний bucket + UplinkPadMax`, но не меньше 64 KiB;
- сервер ограничивает тело uplink `MaxUplinkBodyBytes = 1 MiB`;
- сообщение в mux - `defaultMaxMessageSize = 16 KiB` (задаётся транспортом).

### Паддинг

`Padding.PadLen(size)`:

1. если в профиле есть `TargetBuckets` - берётся первый bucket `>= size`,
   паддинг = `bucket - size` (точные размеры, как у медиа-чанков);
2. иначе `stealth.PacketShaper`: `MinBytes = size + MinPad`, добивает до
   `MaxPad` с треугольным распределением у среднего.

Uplink дополнительно паддится окном `UplinkPadMin/Max` - POST маленький,
раздувать его до размера медиа-чанка нельзя.

## 4. Downlink

Режимы (`DownlinkMode`): `stream` (по умолчанию) и `chunked_poll`.

Заголовки ответа:

| заголовок | значение |
| :--- | :--- |
| `Content-Type` | `StreamContentType` профиля, иначе `application/octet-stream` |
| `Accept-Ranges` | `bytes` |
| `Cache-Control` | `StreamCacheControl` профиля, иначе `no-store, no-transform` |
| `Pragma` / `Expires` | `no-cache` / `0` |
| `X-Accel-Buffering` | `no` |
| `ETag` | стабильный hex-тег на сессию |

`Content-Length` намеренно не ставится: длина потока заранее неизвестна.

Range-план (когда профиль задал `RangeChunks`):

- `NextRangeChunk()` выбирает размер следующего куска по весам;
- `NextRangeGap()` - пауза между кусками (`RangeGapMin/Max`);
- `RangeTotalFor(sessionID, path)` - синтетический "размер файла",
  детерминированный FNV-1a от `sessionID + "\x00" + path` в
  `[RangeTotalMin, RangeTotalMax]`;
- каждый ответ - `206 Partial Content` + `Content-Range: bytes s-e/total`.

Без `RangeChunks` - один длинный поток, ограниченный `MaxStreamDuration`
(12 min) и `MaxStreamBytes` (36 MiB), после чего ротация с паузой.

В начале каждого ответа уходит KEEPALIVE-кадр. Разреженный флаш: если в
буфере `<= 8` кадров и `<= 32 KiB`, ответ флашится не сразу, а с небольшой
задержкой - чтобы пачка мелких кадров уехала одним write.

## 5. Uplink

Метод - `POST` или `PUT` (задаётся `RequestSpec.Method`). Тело:

- сырой HST1-кадр, либо
- шаблон `BodyTemplate` с плейсхолдером `{{PAYLOAD_B64}}`:
  `base64.StdEncoding` для JSON, `url.QueryEscape(base64.RawURLEncoding)`
  для `application/x-www-form-urlencoded`.

Разбор на сервере: сначала пробуется сырой кадр, затем JSON/форма - поле
`data`, затем `PayloadField`, затем любое строковое поле; поддерживаются
4 base64-алфавита.

Батчинг: `UplinkBatchWindow` (20 ms), растёт до `min(8xbase, 120 ms)` только
при включённом pipelining и непустой очереди; флаш по
`MaxUplinkBatchBytes` (32 KiB).

`MaxUplinkInflight` - по умолчанию 1, жёсткий потолок 8. Ретрансмиты
занимают отдельные слоты `resendSlots = MaxUplinkInflight / 2`, чтобы не
вытеснять новые кадры.

`UplinkPipelining = true` - `Send` возвращается после постановки в очередь;
строгий режим ждёт ACK `sendAckTimeout = 20 s`.

Ответ:

- `AckHeader` (по умолчанию `X-Request-Id`) = `seq` принятого кадра;
- статус и тело - `UplinkResponse` (у медиа-профилей `204 No Content`);
- `NackHeader` = первый недостающий `seq`.

## 6. Восстановление

Курсор downlink (`CursorPlacement`):

| режим | где курсор |
| :--- | :--- |
| `query` | `?cursor=N` в URL |
| `header` | `X-HS-Cursor` |
| `none` | нигде; сервер продолжает с `ackedCursor` |

`none` - не "курсор 0": сервер отличает отсутствие параметра
(`requestCursorPresent`) от явного нуля, иначе после реконнекта он начал бы
поток заново.

Replay-ring: `DownlinkReplayBytes` (4 MiB движок / 16 MiB jellyfin). Пока
кольцо не переполнено, сервер держит неподтверждённые кадры; `ack(cursor)`
снимает всё `<= cursor` (монотонный guard: `cursor > dlAcked &&
cursor < dlNextSeq`). Переполнение паркует reader на 5 ms - backpressure, а
не разрыв.

Если клиент вернулся с курсором ниже `dlMinSeq` (данные уже выброшены):

1. `snapshotFrom` возвращает `needReset`;
2. сервер делает `resetDownlink()` (generation++), сбрасывает seq/acked;
3. клиент видит смену epoch и перезапускает поток.

### Epoch и generation

- Сервер штампует `generation` (случайный u32) в каждый кадр как `epoch`.
- Клиент помнит epoch. Смена epoch в `observeServerGeneration` -> сброс
  uplink-seq, `downlinkNext = 1`, `cursor = 0`, фатально
  `server session restarted`.
- Кадр `frameEpochReset` - то же по явному сигналу сервера.
- `frameClose` - фатально `peer closed`.
- `seq > expected` (дырка в downlink) - фатально.

### NACK-цикл uplink

Exit держит `ReorderingBuffer` на `seq` входящих POST'ов:

- `Missing()` - первый пропущенный `seq`;
- `CheckDeadline` - если дырка не закрылась за `ReorderTimeout`, сессия
  рвётся с `uplink reorder timeout`;
- если профиль задал `NackHeader`, exit пишет туда `Missing()` в ответе на
  пришедший вперёд кадр. Клиент достаёт исходный кадр из таблицы
  `Client.frames` (`uplinkMaxFrames = 256`) и **перепостит его под исходным
  `seq`** (`retransmitMissing`, троттлинг `uplinkNackResendGap = 50 ms`).
  Дырка закрывается за один RTT, а не за целое окно реордера.

Повтор pipelined-профиля идёт мимо `retry.Gate` (strict - через гейт),
не удваивает `UsefulSent`/`MessagesSent`, и поздний таймаут уже доставленной
копии (`uplinkFrame.delivered`) не рвёт сессию.

`Normalize` не даёт поставить `UplinkAttemptTimeout >= ReorderTimeout/2`:
попытка обязана успеть, оставив окно на ретрансмит.

### Классификация ошибок

Фатальны (`fatalDownlink` -> `ErrTransportReset`):

- HTTP 4xx на downlink (токен/роль/pin - повтор бессмыслен);
- чужой `sessionID`, смена generation, `frameEpochReset`, `frameClose`,
  дырка в `seq`;
- потерянный/чужой кадр на reorder-буфере exit.

Не фатальны (тихий реконнект с курсора, backoff `500 ms -> 15 s` +
`0..25 %` jitter):

- `EOF`, idle-таймаут, сетевые ошибки, 5xx;
- `context.Canceled` на живом родительском контексте.

4xx на uplink - фатально; 5xx/сеть - retryable; несовпадение ACK в
pipelined-режиме - retryable.

## 7. Холодный старт

`dialGate` (`colddial.go`): ровно один лидер устанавливает TCP+TLS, остальные
запросы (decoy, downlink, первая uplink-пачка) ждут его **заголовков**. На
холодном старте профиль с `MaxUplinkInflight = 4` + decoy + GET давал бы 6-8
одновременных рукопожатий в блокированный edge; теперь одно.

- `done(err)` освобождает гейт; при ошибке гейт остаётся холодным, следующий
  становится лидером;
- после прогрева число соединений не ограничивается (HTTP/1.1-выходу нужен
  второй сокет, `MaxConnsPerHost = 1` дал бы дедлок);
- `NotifyNetworkChanged` -> `CloseIdleConnections` + `gate.reset()`.

Decoy-запросы:

- первый decoy ждёт `downlinkReady()` или свой `Delay`/`IntervalMin` - decoy
  не должен конкурировать с рукопожатием;
- `Once`-decoy проигрывается один раз и не повторяется после смены сети или
  выхода из `DeepIdle` (`ranOnce`);
- таймаут 10 s, тело вычитывается не больше 64 KiB.

Backoff на таймаут TLS-handshake - `netpolicy.HandshakeBackoff`: первая
повторная попытка через `HandshakeFirstRetry = 3 s` (условия меняются: другой
адрес, MSS-кап), дальше `HandshakeTimeoutBase = 12 s + rand(0..3 s)`.
`HandshakeTimeout` классифицируется раньше `FastRetry`, иначе первые две
попытки шли бы через 300 ms и продолжали заливать блок.

## 8. Контракт MimicProfile

Движок фиксирует (профиль изменить не может):

- layout 52-байтного заголовка, версию, набор `kind`;
- счётчики `seq`/`ack`, семантику курсора и replay-кольца;
- разбор Range и формат `Content-Range`;
- механику reorder-буфера и NACK;
- классификацию fatal/retryable.

Профиль задаёт:

| поле | смысл | дефолт |
| :--- | :--- | :--- |
| `Name` | имя профиля для логов | - |
| `DownlinkSpecs` / `UplinkSpecs` | `RequestSpec{Method,Paths,Query,Headers,ContentType,BodyTemplate,PayloadField}` | `GET /media/{id}`, `POST` |
| `SessionPlacement` | где живёт токен (`cookie`/`bearer`/`header`/`query`/`media_browser`) | - |
| `DownlinkMode` | `stream` / `chunked_poll` | `stream` |
| `MaxStreamDuration` / `MaxStreamBytes` | бюджет одного downlink-ответа | 12 min / 36 MiB |
| `RangeChunks` / `RangeTotal*` / `RangeGap*` | план bounded Range | пусто -> один поток |
| `StreamContentType` / `StreamCacheControl` | заголовки ответа | octet-stream / no-store |
| `Padding` | `MinPad`/`MaxPad`/`TargetBuckets` | 0/0/пусто |
| `UplinkBatchWindow` / `MaxUplinkBatchBytes` | батчинг POST | 20 ms / 32 KiB |
| `MaxUplinkInflight` | параллельные POST | 1 (кап 8) |
| `UplinkPipelining` | `Send` без ожидания ACK | false |
| `UplinkPadMin/Max` | окно паддинга POST | 0/0 |
| `MaxPlausibleUplinkBody` | потолок тела POST | 0 (только batch) |
| `UplinkResponse` | статус/тело принятого POST | 200 `ok` |
| `ReorderTimeout` / `UplinkAttemptTimeout` | окно дырки / бюджет попытки | 2 s / бюджет запроса |
| `NackHeader` | заголовок первого `Missing()` | пусто |
| `AckHeader` | заголовок ACK | `X-Request-Id` |
| `DownlinkReplayBytes` | размер replay-кольца | 4 MiB |
| `AckInterval` | интервал ACK-кадров | 12 s |
| `CursorPlacement` | где курсор | `query` |
| `DecoyRequests` | фоновые запросы-заглушки | пусто |
| `ForceHeaders` | заголовки на каждый ответ exit | пусто |
| `MaxMediaRateBps` | потолок битрейта downlink | 0 (off) |
| `WireMagic` | подмена магии кадра | `HST1` |
| `UTLSProfile` | отпечаток TLS | профиль по умолчанию |

Ограничения, которые `Normalize` навязывает: `NackHeader != AckHeader`,
`UplinkAttemptTimeout < ReorderTimeout/2`, `WireMagic` - 4 печатных ASCII,
`UplinkResponse.Status` - 2xx.

## 9. Что видит наблюдатель

Без валидного токена запрос попадает в decoy-ветку:

| ситуация | ответ |
| :--- | :--- |
| метод не GET/POST/PUT | `405` (decoy-страница) |
| движок не инициализирован | `503` |
| токен отсутствует/просрочен/чужая роль | `fallbackHandler` профиля или `404` decoy |
| тело uplink больше лимита | `413` |
| битое тело/кадр/SID | `400` |
| дырка в reorder | `409` |

Все ответы пишет decoy-writer: HTML из `DecoyDir` (SPA-fallback на
`index.html`), либо JSON `{"error":"not_found"}` для `/api/*` или
`Accept: application/json`. Заголовки: `Content-Type` по расширению,
`Cache-Control: public, max-age=300`, `ETag` (`sha256[:8]`), `Last-Modified`,
`X-Content-Type-Options: nosniff`; `Server`/`X-Powered-By` снимаются;
`If-None-Match`/`If-Modified-Since` дают `304`.

С валидным токеном трафик неотличим от стрима того сервиса, под который
написан профиль: тот же `Content-Type`, тот же `Server`, тот же Range-паттерн.

## 10. Инварианты

- Заголовок 52 байта, `ver = 1`, `kind` = 1/2/4/8; иное - ошибка кадра.
- Тело DATA - `len || msg`, сумма длин совпадает с `payloadLen`.
- `ack` в каждом кадре; отдельного ACK-кадра нет.
- Курсор `none` отличается от `cursor=0`.
- `UplinkAttemptTimeout < ReorderTimeout/2`.
- `NackHeader != AckHeader`.
- 4xx - фатально; `EOF`/5xx/сеть - тихий реконнект с курсора.
- Один лидер на холодном старте; после прогрева соединения не ограничены.
- `Once`-decoy не повторяется после смены сети.
