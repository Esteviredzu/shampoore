# silo — S3-объекты как байтовый канал (движок `sobj`)

Туннель внутри S3-совместимого хранилища. Клиент пишет объекты в свой префикс,
exit читает их (и наоборот). Снаружи — обычный клиент MinIO/S3: SigV4,
`ListObjects`, `PutObject`, `GetObject`.

**Механика живёт в `internal/provider/s3`.** Этот пакет — профиль silo: layout
ключей и префиксы, дефолты формы трафика, relay-контейнер MinIO, Caddy-guard,
секреты, поля панели и `shampoore://`. Ниже описано, что остаётся здесь;
про формат объекта, конвейеры, удаление и TTL — `internal/provider/s3/README.md`.

## 1. Звено в цепочке

```
SOCKS5/TUN → TUN1 → SPV2 → Pipe.SendMessage → PutObject (S3) → bucket
                                                              │
exit ← GetObject/ListObjects ← тот же bucket ← SPV2 ← TUN1 ←──┘
```

Транспорт двунаправленный, но каждая сторона только пишет в свой префикс и
только читает из чужого. Relay-нода держит MinIO-контейнер; Caddy пускает к
нему только SigV4 с известным access key.

## 2. Префиксы и объект

```
<tunnel_id>/[users/<user_id>/]c2s/    — пишет клиент, читает exit
<tunnel_id>/[users/<user_id>/]s2c/    — пишет exit, читает клиент
```

`tunnel_id` — namespace маршрута (`route-<id>` / `route-<parent>-<child>`,
дефолт `default`); в multiuser добавляется `users/<user_id>/`. Роли меняют
`writePrefix`/`readPrefix` местами.

Объект — пачка сообщений без общего заголовка:

```
len_1 u32 || msg_1 || len_2 u32 || msg_2 || ...
```

Имя объекта по умолчанию — `msg_<серия>`: непрерывный счётчик в 19 цифр
(`s3.SeqKeyLayout`, например `msg_0000000000000000001` с шагом `+1`), поэтому
читатель предсказывает следующий ключ и делает GET до LIST. Объекты старой
сборки (`msg_<UnixNano>_<rand>`) остаются читаемыми: `ParseSeqKey` их не
принимает, читатель для них откатывается на LIST, а счётчик писателя в
`Start` поднимается выше их номеров (`initializeWriteSeq`), чтобы новые ключи
сортировались после старых. `ParseUserFromKey`/префиксы от формата ключа не
зависят.

## 3. Профиль silo

MinIO стоит на своей ноде, запросы бесплатны, поэтому `silo.Profile()`
использует полный конвейер движка, а не исторический «один объект на флаш»:

| параметр | значение |
| :--- | :--- |
| объект | 256–512 KiB |
| flush / batch window | `ASAPFlush=false`, `BatchWindowMs = 25 ms` (при потоке writer копит до `MinObjectKB`, потолок — общий `maxCoalesceWindow = 250 ms`) |
| upload / fetch воркеры | 3 / 6 (окно чтения 16) |
| удаление | батч `RemoveObjects` по 500 ключей, флаш 200 ms, `DeleteOnRead=true` |
| TTL / квота | `ObjectTTL = 60 s` (sweeper как страховка от мусора мёртвого клиента), квота не задана |
| ключи / чтение | `SeqKeyLayout` + `SpeculativeFetches = 3` (GET до LIST) |
| поллинг | 50 ms (floor 40), burst 10 ms × 20, `QuietPollAfter = 30 s` |
| стелс | `HeaderMode=sdk`, HTTP/1.1, `BucketLookup=auto` |

Новые ключи `transport_json` (`upload_workers`, `fetch_workers`,
`delete_batch`, `object_ttl_s`, `max_bucket_mb`, `header_mode`, `region`,
`bucket_lookup`, `http2`, …) — `omitempty` и по умолчанию берут значения
профиля. Старый JSON, ссылка и QR-код остаются валидными.

## 4. Поллинг

База — `poll_interval_ms` (дефолт профиля 50 ms, floor профиля 40 ms): legacy
маршруты в БД панели несут `poll_interval_ms: 10`, они не отвергаются, а
поднимаются до 40 в `Validate`. Дальше — AIMD: после доставки немедленный
раунд и 20 быстрых по 10 ms; тишина дольше `QuietPollAfter = 30 s`
прибавляет шаг `base/4` до 1 s; `Idle`/`DeepIdle` растягивают до 2 s / 10 s.
Ошибки LIST — `500 ms → 15 s` с джиттером, `3` подряд → `Degraded()`, и
`bond` убирает трубу из ротации.

## 5. Релизная доставка

Своего ARQ нет: потеря объекта восстанавливается уровнем выше (TUN1 рвёт
эпоху). Ошибка PUT теперь **рвёт сессию** (`ErrPipeReset`) вместо возврата
ошибки из `SendMessage` — кадры не теряются молча.

## 6. Старт

`Start` (`AsyncStart`, не блокирует сборку):

1. закрывает idle S3-соединения;
2. берёт слот `retry.Gate` (`silo/<endpoint>/<bucket>[/<user>]`);
3. `ensureBucket` в бюджете `bucketTimeout = 5 s`;
4. второй слот гейта на инициализацию курсора (`cursorInitTimeout = 5 s`).

Гейт нужен потому, что bootstrap — это несколько HTTP/1.1-запросов к одному
эндпоинту. Здоровый поллинг слот не берёт — только ретраи в error-состоянии.

## 7. Что видит наблюдатель

Обычный S3-клиент над uTLS-транспортом `provider/s3`:

- uTLS HTTP/1.1/HTTP2 по `http2`, UA и заголовки по `header_mode`;
- `DisableCompression` + `Accept-Encoding: identity` (minio-go сам разбирает
  S3 XML и не умеет gzip/br);
- SigV4 со статическими кредами.

Caddy-гард на relay-ноде:

- проксирует только `Authorization: AWS4-HMAC-SHA256 Credential=<access_key>/*`;
- `header_up Accept-Encoding identity`;
- `/minio`, `/minio/*` → `404`;
- всё остальное → `404`-страница с `ETag "silo-decoy-v1"` или `304`.

MinIO запускается `MINIO_BROWSER=off`, публикуется только на `127.0.0.1:<port>`
(Caddy в host-сети).

## 8. Шифрование и мультиюзер

`Pipe` оборачивается ровно один раз:

- клиент — `WrapClientPipe(pipe, password, userID)`;
- одиночный сервер — `WrapServerPipe`;
- multiuser — `WrapServerPipe{RequireHandshake: true, ResolvePassword}`.

Пустой пароль — жёсткая ошибка, fail-closed. Ключ — `Settings.EncryptionPassword`,
иначе legacy `cfg.encryption_password`; per-user — `NewRegistryPasswordResolver`.

Супервизия multiuser — `internal/transport/muserserver`; silo пишет только
`Dial` (своя сессия на активного пользователя, общий `minio.Client`).

## 9. Инварианты

- Объект — `len u32 || msg`, без своего заголовка и magic.
- Порядок — по ключу, голова чтения монотонна (`StartAfter` + `contiguousListed`).
- `poll_interval_ms < 40` поднимается до 40, не отвергается.
- Ключи — непрерывный счётчик (`msg_<19 цифр>`, шаг +1); при старте счётчик
  поднимается выше уже лежащих в бакете ключей, включая legacy
  `msg_<seq>_<rand>`.
- История длиннее 16 объектов не переигрывается на старте.
- Три ошибки подряд → `Degraded()`, `bond` убирает трубу из ротации.
- Пустой `encryption_password` — ошибка сборки.
- Общий пул клиента переживает `Stop`.
