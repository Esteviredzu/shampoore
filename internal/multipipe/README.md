# Агрегация каналов (`bond`, `flowmux`)

Мета-транспорт `multi` собирает несколько уже собранных транспортов в один
канал. Оба агрегатора - чистые: субфлоу уже зашифрованы своим `SecurePipe`,
второго шифрования нет. Формат кадра субфлоу - `TUN1` (см.
`internal/multiplexing/README.md`).

```
поток пользователя
      |
   bond / flowmux          <- один StreamMultiplexer
      |
  subflow TUN1 x N         <- по одному tunnel.New на субфлоу
      |
  sws / jellyfin / silo / livekit / yandex / ...
```

Две стратегии решают разные задачи:

| стратегия | что делает | свой формат |
| :--- | :--- | :--- |
| `bond` | склеивает трубы в **один** канал, байты одного потока распределяются по всем трубам | да, `BP01` |
| `flowmux` | раскидывает **потоки** между трубами целиком | **нет** |

По умолчанию для `multi` - `bond` (`strategies.go`, порядок `bond,flowmux`).

## `bond`: два слоя TUN1

Главный источник путаницы, поэтому явно:

```
внешний TUN1        <- mux пользовательских потоков поверх connTransport
  `- BP01-кадр      <- обёртка bond
       `- внутренний TUN1 (субфлоу) <- tunnel.New по каждой трубе
            `- SecurePipe + транспорт
```

`tunnel.New` вызывается дважды: один - внутри каждой трубы (обычная пара
кадров), второй - поверх `connTransport`, который распределяет BP01-кадры по
трубам. Пользовательские потоки живут во внешнем TUN1; BP01 несёт уже
закодированные TUN1-байты.

## `bond`: кадр BP01

Заголовок 20 байт:

```
 0     4      8       12      16      20
 +-----+------+-------+-------+-------+
 | seq | ack  |ackSes |session| len   |
 | u32 | u32  | u32   | u32   | u32   |
 +-----+------+-------+-------+-------+
```

- `seq` - номер data-кадра. `seq = ^uint32(0)` (`seqAck`) помечает **control**-кадр.
- `ack` - кумулятивное подтверждение.
- `ackSession`/`session` - идентификаторы сессий для сброса при смене пира.
- `len` - длина payload; `maxFramePayload = 64 KiB`.

Control-payload: `magic "BP01"` + `kind` + аргументы `u32`:

| kind | имя | аргументы |
| :--- | :--- | :--- |
| 1 | `controlPing` | `probeID`, `txMs` |
| 2 | `controlNack` | список пропущенных `seq` |
| 3 | `controlPong` | `probeID` |
| 4 | `controlAck` | `highestRecv` + SACK-диапазоны (`start`,`end`), до 64 диапазонов |

`maxNackSeqs = 32`, `maxSackRanges = 64`.

## `bond`: планировщик

Каждая труба ведёт метрики:

- SRTT/RTTVAR (RFC-6298, кламп 500 us...30 s);
- min-RTT по 3 бакетам по 10 s;
- BTL-bandwidth и EWMA `lossRate` (`+1/8` на потерю, `-1/8` на успех, без
  seed-значения 1.0 - иначе один NACK делал трубу "100 % lossy"; затухание
  после 10 s, полураспад 20 s);
- penalty страгглера `srtt/fastSRTT - 1`.

Выбор трубы (`pickDelayAwarePass`):

1. сортировка по **времени доставки** (`queuedBytes/полоса + srtt/2`), полоса -
   только тай-брейк. Раньше выбирали по полосе, и труба с завышенной оценкой
   после bulk-передачи забирала все мелкие кадры;
2. интерактивный кадр (`<= smallDatagramBytes = 1400`) не уходит на трубу,
   которая медленнее на `interactiveArrivalSkew = 60 ms`;
3. bulk-кадр может уйти на "голодную" трубу (`queued == 0 && inflight == 0`) с
   допуском `slowArrivalSkewIdle = 2 s` - иначе агрегация вырождалась в одну
   быструю трубу и `silo`/`jellyfin` не получали ни одного чанка;
4. не измеренная труба (`bwSamples == 0`) не выбирается на **простаивающем**
   пуле; она остаётся в пуле и возвращается, как только пул занят.

Демоушн страгглеров (`isStragglerRTT`):

- `srtt > 6 x fastSRTT + 150 ms`, пол 40 ms - труба 120-200 ms рядом с 40-ms
  `sws` остаётся в ротации;
- `lossRate > stragglerLossLimit = 0.25` - только для труб с RTT-сэмплами
  (у холодной нет доказательств дефекта);
- `quarantineUntil` - 15 s после позднего NACK.

Демоушн исключает трубу из data-ротации, но не убивает: она остаётся в пуле.

## `bond`: окно и кредит

| параметр | значение |
| :--- | :--- |
| `maxSentChunks` | 8192 |
| `maxSentBytes` | 20 MiB |
| `maxDynamicWindowBytes` | 20 MiB |
| `maxDynamicWindowChunks` | 8192 |
| `maxWindowChunks` | 8192 |
| `maxReorderChunks` | 4096 |
| `minDynamicWindowChunks` | 2048 |
| `maxReadyChunks` | 4096 |
| `maxReadyQueueBytes` | 12 MiB |
| `minCreditChunks` | 2 MTU при `inflight == 0` |
| `unmeteredInflightChunks` | 64 |
| `inflightBDPFactor` | 1.5 (per-tube cap) |
| BDP-фактор окна соединения | 2.0 |

Окно считается от **самой медленной здоровой** трубы с реальным
`inflightBytes > 0` (`maxDuration`, не медиана). Раньше окно считалось по
медиане, и медленная труба не получала in-flight, а простаивающая с огромным
RTT раздувала окно.

Динамическое окно не режется до BDP самой быстрой трубы: пол -
`minDynamicWindowChunks x число живых труб` в пределах `maxWindowChunks`,
BDP считается как `2.0 x totalBW x activeMaxRTT`. Per-tube cap считается от
измеренного `bw` **без** bandwidth-floor: 4 MiB/s floor на 900-ms трубе
разрешал мегабайты in-flight, то есть десятки секунд backlog.

## `bond`: восстановление потерь

- `ackDelayMax = 10 ms` для активного потока, `idleAckDelay = 100 ms` в простое;
  ACK несёт `highestRecv` + SACK-диапазоны.
- `nackLoop` (jitter 200 ms) шлёт `controlNack` со списком `missing seq`;
  `handleNack` батчит валидные `unacked`, отбрасывает преждевременные
  (`expectedNackDelay`), дубликаты и опоздавшие >2xRTO (исходная труба
  карантинится на 15 s), раздаёт по `maxRetransmitWorkers = 4`.
- Возрастной хеджинг (TLP): спекулятивный дубль "застрявшего" чанка на самую
  быструю трубу при `age > 1.5 x minRTT` (но не меньше `srtt + rttvar`),
  только если исходная труба не lossy (`lossRate <= hedgeLossCeiling = 0.20`),
  плюс RTO-просрочка и HOL-давление. Бюджет `maxTLPHedges = 8`, overhead
  `tlpOverheadMaxRatio = 0.05`. Хедж считается только по возрасту.
- `defaultNackInterval = 200 ms` намеренно не 100: на 100 ms bulk давал
  7-26 % ретрансмитов, потому что NACK уходил раньше, чем кадр доезжал по
  медленной трубе.

Смерть трубы не хоронит её кадры: `releaseSentOn` отвязывает
неподтверждённые записи (`entry.sf = nil`), но оставляет их в окне по `seq`.
Иначе кадр ждал RTO мёртвой трубы, а её `lossRate > hedgeLossCeiling`
запрещал хедж. `handleNack` такие записи (`origSF == nil`) отправляет сразу,
с паузой по `entry.lastResend`; `reattachSent` привязывает кадр к трубе,
которая его реально повезла.

## `bond`: liveness

- `LivenessExpired` сравнивает `probeSentAt`/`lastPong`/`lastRecv`; любой
  принятый кадр через `sched.NoteRecv` - доказательство жизни. Pong, застрявший
  за bulk-очередью, не паркует работающую трубу.
- Парковка - `MarkParked(parkedProbeBackoff = 10 s)` **без** `recordLoss`:
  liveness != потеря данных.
- `MarkDead` тоже не пишет loss. Loss копится только из NACK/TLP
  (`RecordLoss`). Раньше `MarkDead` накручивал `lossEWMA`, холодные трубы
  переваливали 0.25, демоутились и пул навсегда оставался "cold".
- `confirmed`/`everReady` ставит **только** входящий трафик (`MarkAlive`).
  Успешный send ставит отдельный `warm`, который лишь завершает стартовый
  fan-out дублей; keepalive не подтверждает трубу.
- Keepalive: 10 s в Active, 30 s в Idle, 60 s в DeepIdle. `Degraded()`-трубы
  получают редкий probe (`degradedProbeInterval = 5 s`) вне data-ротации.

## `bond`: старт

Старт ступенчатый (`multipipe/stagger`), порядок случайный на каждый `Start`:
первая труба - сразу, каждая следующая - через накопленные
`1.5 s + rand(0.5...2.0 s)`.

`Start` не берёт первую трубу, отрапортовавшую `Start() == nil`: он ждёт
`transport.WaitReady` с бюджетом `startReadyBudget = 4 s` и собирает все трубы,
ставшие готовыми за `readyCollectWindow = 800 ms`. Иначе единственной активной
трубой оказывался `silo` и HELLO висел ~30 s при уже "подключённом" клиенте.

Состояния трубы (`status`): `pending` (слот ещё не открылся), `connecting`
(первый dial или реконнект), `dead` (работала, сейчас нет), `ready`.
`degraded` наружу **не** отдаётся: парковка/демоушн/штраф - решения
планировщика, а не дефект.

## `bond`: рестарт трубы

`readLoop` классифицирует `ErrPipeReset`/`ErrTransportReset`/`io.EOF`,
запоминает реальную причину в `exitErr` и в `defer` просит рестарт.
`superviseLoop` (тик 1 s) уважает `restartAt` из backoff
`300 ms -> 30 s`, иначе постоянно падающая труба рестартовала бы на каждом
тике. Рестарты сериализованы общим `retry.Gate` (ключ `bond/<name>`).

`SelfHealing()`-транспорты (`sws`, `silo`, `livekit`) bond не рестартует: их
реконнектом владеет сам транспорт, но идёт он через тот же гейт.

## `bond`: backpressure

- ready-очередь ограничена **байтами** (12 MiB), не только
  `maxReadyChunks = 4096`;
- переполнение - парковка reader на `readySpace`/`closed`/`failed`/`ctx`, а не
  `bc.fail(...)`. Медленный потребитель на телефоне тормозит пира, но не рвёт
  туннель; голова reorder остаётся в карте до успешной постановки.
- `sendChunk` ограничивает попытку `unconfirmedSendTimeout = 1.5 s` только
  когда `!confirmed` **и** есть `hasConfirmedOther`; без здоровой альтернативы
  бюджет полный (иначе retransmit-шторм).

## `flowmux`

Без своего формата: по одному `tunnel.New` на субфлоу, выбор трубы на
`OpenStream`.

`compositeScore` = эффективный BW / latency-penalty (`scoreRefRTT = 200 ms`) +
rttvar / load-penalty (`active/avg`, `queued/effBW`), x `exp(-0.7*errRate)`,
с cap доли `bwShareCapFactor = 1.5` от медианы.

`latencyAwareCandidates` режет страгглеров относительными порогами: при лучшем
RTT < 200 ms порог `2.5xлучшего + 150 ms`, иначе абсолютные 400 ms; пол 40 ms.
Lossy-субфлоу исключаются, перегруженные тримятся.

Cooldown на ошибку open: `subflowSoftCooldown = 1 s` на обычную ошибку,
`subflowFailCooldown = 5 s` только на `ErrTransportReset`. Если все трубы в
cooldown - ждёт до 5 s и повторяет один раз, а не отдаёт ошибку сразу.

`watchSubflows` не удаляет умершую трубу: помечает `dead`, оставляет в пуле,
`recoverLoop` (тик 1 s, backoff `2 s -> 30 s` + jitter `+0..backoff/2`)
перезапускает через `retry.Gate` (ключ `flowmux/<name>`). Серия неудачных
`OpenStream` (`degradedOpenFailures = 2`) переводит живую трубу в `degraded`
(штраф, но маршрутизация продолжается); успешный open возвращает `ready`.

Старт - тот же `stagger`; `Start` возвращается после готовности первого слота,
остальные подключает `adoptLateStarts`.

## Инварианты

- `bond`/`flowmux` не шифруют повторно: субфлоу уже под `SecurePipe`.
- `bond`: `seq = seqAck` помечает control-кадр; payload начинается с `BP01`.
- `bond`: окно не режется до BDP самой быстрой трубы.
- `bond`: `MarkDead` не пишет loss; loss - только NACK/TLP.
- `bond`: `confirmed` ставит только входящий трафик.
- `bond`: рестарт трубы уважает backoff и общий `retry.Gate`.
- `bond`: переполнение ready-очереди - backpressure, а не разрыв.
- `flowmux`: своя труба на каждый субфлоу, своего кадра нет.
- `flowmux`: умершая труба остаётся в пуле и ретраится.
- Наружу отдаются только 4 состояния: `pending`/`connecting`/`ready`/`dead`.
