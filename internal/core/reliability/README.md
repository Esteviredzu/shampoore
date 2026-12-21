# Надёжная доставка (RSB2, ReliableSession, KCP)

Два независимых механизма поверх `SecurePipe`:

- **RSB2 / `ReliableSession`** - своя реализация над `transport.Pipe`:
  последовательности, чанки, ACK, ретрансмит с экспоненциальным backoff.
  Используется `yandex` (доска не даёт ни порядка, ни подтверждений).
- **KCP** (`xtaci/kcp-go/v5`) - готовая ARQ поверх `transport.Pipe`,
  используется `engine/meet` (`yandex_telemost_*`), где канал рвётся
  (VP8-кадры, потеря пакетов), и нужна собственная агрессивная ретрансмиссия.

`bond` имеет свой транспортный уровень (BP01, SACK/NACK/TLP) - см.
`internal/multipipe/README.md`, здесь его нет.

## RSB2: конверт

Заголовок 67 байт, big-endian:

```
 0    4   5    6   7          23         39        43        45       47
 +----+---+----+---+----------+----------+---------+---------+--------+
 |RSB2|ver|kind|rsv| session  | sender   | seq u32 | chunk   | total  |
 | 4B |1B |1B  |1B |  (16 B)  |  (16 B)  |         | idx u16 | u16    |
 +----+---+----+---+----------+----------+---------+---------+--------+
 47        63       67
 +---------+--------+
 |  tid    | len u32| data...
 | (16 B)  |        |
 +---------+--------+
```

- `magic` = `RSB2`, `ver` = 1.
- `kind` = 1 (DATA) или 2 (ACK).
- `session` - идентификатор отправителя, `sender` - идентификатор получателя
  (в ACK наоборот, чтобы подтверждение адресовалось исходной сессии).
- `seq` - номер сообщения (не чанка).
- `chunkIdx`/`total` - позиция и число чанков одного сообщения, `<= 65535`.
- `tid` - идентификатор передачи; различает повторные попытки одного сообщения.
- `len` - длина чанка записи.

ACK-кадр содержит только заголовок (`kind=2`), `seq` подтверждает доставленное
сообщение целиком (кумулятивно).

Размер чанка: `cfg.ChunkSize`, иначе `DeriveChunkSize(pipe.MaxMessageSize())`
(оставляет запас на конверт). Предел собранного сообщения -
`maxAssembledMessageSize = 4 MiB`.

## RSB2: передача

`Send`:

1. Ждёт места в окне (`cfg.Window`, по умолчанию 64 неподтверждённых
   сообщений), максимум `sendWindowTimeout = 10 s`. Таймаут - ошибка, а не
   блокировка навсегда.
2. Кодирует сообщение в чанки, кладёт `pendingPacket` с ключами
   `transferKey("d", sessionID, "", seq, chunkIdx)`.
3. Будит `retryLoop`.

`retryLoop` каждые `retryScanInterval = 100 ms` проверяет `lastSentAt +
retryDelay`; `retryDelay` растёт `initialRetryDelay = 1 s -> maxRetryDelay = 10 s`
(x2), сбрасывается при новом пакете.

Ключ кадра - `transferKey` (`strings.Builder` + `strconv`, без
`fmt.Sprintf`): на горячем пути ключ строится без аллокаций строки формата.
Ключ нужен, чтобы транспорт мог удалить уже доставленный кадр
(`DeleteMessage`, есть у `yandex`/`silo`).

`processChunk` при `totalChunks == 1` кладёт кадр в `completedPackets` без
создания карты и сборки - быстрый путь для мелких сообщений.

## RSB2: приём и порядок

`Receive` отдаёт сообщения строго по `seq`:

- `nextReceiveSequence` - ожидаемый номер;
- чанк с `seq > nextReceive + maxReorderDistance = 256` - ошибка (защита от
  мусора);
- `nextACKSequence` инкрементится при выдаче сообщения; ACK батчится
  `cfg.AckBatchMs` (20 ms) либо отправляется сразу при `AckBatchMs = 0`;
  `AckDisabled` выключает подтверждения (только для тестов/диагностики).

Кумулятивный ACK: подтверждение `seq=N` снимает все `pendingPackets` с
`sequence <= N`.

## RSB2: смена удалённой сессии

`acceptRemoteSession` фиксирует первый `sessionID`, дальше:

- тот же `sessionID` - норма;
- другой, но `sessionCooldown = 5 s` ещё не истёк - кадр отбрасывается
  (защита от мигания);
- иначе - смена пира: очереди и `completedPackets` очищаются,
  `nextReceiveSequence`/`nextACKSequence` обнуляются, счётчики сбрасываются.
  Exit после реконнекта получает новую сессию и не ждёт старых кадров.

`ErrPipeReset` от транспорта -> `handlePipeReset`; `io.EOF` -> `ErrTransportReset`.
Оба доезжают до мультиплексора как сброс эпохи.

## KCP

`kcp.Session` оборачивает `transport.Pipe`:

- `conv` (идентификатор соединения) = `kcp_conv` из профиля, иначе
  `crc32(conferenceLink|namespace)` - два туннеля на одной ссылке получают
  разные `conv`;
- `MTU` клампится `min(pipe.MaxMessageSize()-24, 1200)`;
- `Update()` каждые 10 ms, `NoDelay`/`Interval`/`Resend` из профиля;
- выход KCP режется на `MaxMessageSize` и ставится в очередь; переполнение
  очереди (4096 чанков / 8 MiB) отбрасывается - KCP сам перепошлёт;
- `SecurePipe` находится **внутри** KCP (KCP везёт уже зашифрованные байты);
- `Reset()` по `transport reset` (смена пира/реконнект media): сбрасывает
  состояние KCP с cooldown 2 s.

`FECPipe` (Reed-Solomon) может стоять между KCP и `SecurePipe` - см.
`internal/core/security/README.md`.

## Инварианты

- Порядок доставки - по `seq`, дырка держится не дольше окна реордера.
- ACK кумулятивный и подтверждает сообщение целиком.
- Окно `pendingPackets` ограничено, таймаут ожидания места - ошибка.
- Смена `sessionID` пира очищает состояние, а не смешивает старые и новые
  кадры.
- KCP и RSB2 не используются одновременно на одном канале.
