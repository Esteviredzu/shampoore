# silo - S3-объекты как байтовый канал (движок sobj)

Туннель внутри S3-совместимого хранилища. Клиент пишет объекты в свой префикс,
exit читает их (и наоборот). Снаружи - обычный клиент MinIO/S3: SigV4,
`ListObjects`, `PutObject`, `GetObject`.

Движок `sobj` - механика поллинга объекта как байтового канала. Профиль
(имена бакетов, префиксы, TLS-отпечаток, паддинг) принадлежит транспорту, но
здесь он один, поэтому пакет один.

## 1. Звено в цепочке

```
SOCKS5/TUN -> TUN1 -> SPV2 -> записи silo -> PutObject (S3) -> bucket
                                                                |
exit <- GetObject/ListObjects <- тот же bucket <- SPV2 <- TUN1 <-+
```

Транспорт - двунаправленный, но каждая сторона только пишет в свой префикс и
только читает из чужого. Relay-нода держит MinIO-контейнер; Caddy пускает к
нему только SigV4 с известным access key.

## 2. Префиксы и объект

```
<tunnel_id>/[users/<user_id>/]c2s/    - пишет клиент, читает exit
<tunnel_id>/[users/<user_id>/]s2c/    - пишет exit, читает клиент
```

`tunnel_id` - namespace маршрута (`route-<id>` / `route-<parent>-<child>`,
дефолт `default`); в multiuser добавляется `users/<user_id>/`. Сервер ролями
меняет `writePrefix`/`readPrefix` местами.

Объект - пачка сообщений без общего заголовка:

```
len_1 u32 || msg_1 || len_2 u32 || msg_2 || ...
```

Имя объекта: `msg_<UnixNano>_<rand>`, ключ = `writePrefix + name`.
`ContentType: application/octet-stream`, один `PutObject`, без multipart.

Нет magic, нет номера последовательности внутри объекта: и порядок, и
"какие объекты новые" задаёт имя ключа и курсор чтения. Целостность даёт
`SecurePipe` выше.

## 3. Запись

`sendLoop` копит сообщения в буфере и флашит в объект, когда:

- `len(buffer) >= targetSize` (случайный в `[MinFileSizeKB, MaxFileSizeKB]`,
  дефолт 256-512 KiB), либо
- истёк `FlushMs` (50 ms), либо
- очередь `sendCh` пуста (нечего ждать - пишем сразу).

`Stop` досылает остаток с `stopFlushTimeout = 2 s`. Ошибка `PutObject`
возвращается в `SendMessage`: молча терять кадр нельзя.

Лимиты: `max_file_size_kb <= 8192` (больше отвергается при валидации),
`MaxMessageSize = MaxFileSizeKB*1024`, входящий объект читается через
`io.LimitReader(size + 1)`, per-message потолок `64 MiB`.

## 4. Чтение и курсор

`pollOnce`:

1. `ListObjects(Prefix=readPrefix, Recursive, StartAfter=lastKey)`;
2. сортировка ключей лексикографически;
3. `processFile` разбирает объект на сообщения, `advanceReadHead` двигает
   голову монотонно.

Инициализация курсора (`initializeReadCursor`): список префикса, берётся
максимальный ключ. Если истории больше `existingHistorySkipThreshold = 16`
**или** роль не сервер - история пропускается, `lastKey = max`, ключи уходят в
`staleHistory`. Иначе накопленные объекты доставляются, голова двигается.

Это защита от повторной доставки всей истории при первом старте на большом
бакете.

## 5. Поллинг

| параметр | значение |
| :--- | :--- |
| `minAllowedPollIntervalMs` | 100 |
| `defaultPollIntervalMs` | 250 |
| `maxPollIntervalMs` | 1000 |
| всплеск после доставки | `pollBurstPolls = 6` по `pollBurstFloor = 25 ms` |
| окно тишины | `quietPollAfter = 5 s` без реального трафика |
| Idle / DeepIdle | `2 s` / `10 s` |
| rescan | `2 s` / `30 s` / `60 s` |
| удаление | `500 ms` -> `10 s` в Idle |
| watchdog | `downloadSilenceLimit = 15 min` без доставки после того, как трафик был |

Legacy-значения ниже 100 ms (старые маршруты в БД несут `poll_interval_ms: 10`)
**не** отвергаются, а поднимаются до этажа в `Validate` - иначе развёрнутые
silo-маршруты перестали бы собираться.

100 ms-поллинг был причиной ~25 % CPU сервера в простое: каждый pipe крутил
~100 подписанных `ListObjects` в секунду.

После доставки - `delay = 0` и ещё 6 быстрых раундов: следующий объект потока
не ждёт этажа. Тишина удваивает интервал до `maxPollIntervalMs` с +/-20 %
джиттером; `pollWake` (send/сеть/idle) будит мгновенно.

`quietFor` считает активностью реальный трафик (`activityOrigin`/`lastWrite`/
`lastDeliveredAt`), а не сам опрос. Иначе маршрут без трафика навсегда оставался
Active и поллил на полную.

## 6. Надёжность и деградация

Своего ARQ нет: потеря объекта = потеря кадров. Восстанавливает слой выше -
`TUN1` рвёт эпоху, мультиплексор переоткрывает потоки.

- Неполный/битый/превышающий объект откладывается (`deferred`) до
  `incompleteBatchGrace = 30 s` или `incompleteBatchMaxTries = 20`, затем
  удаляется.
- Ошибки `ListObjects`/`PutObject`: экспоненциальный backoff
  `500 ms -> 15 s` + `0..50 %` jitter, лог-троттлинг 15 s.
- `listErrorDegradeAfter = 3` подряд ошибок -> `Pipe.Degraded()`, и `bond`
  перестаёт выбирать трубу для data/control, пока операция не восстановится.
  Иначе сбой `silo` утаскивал бы всю сессию в `chunk seq=0 lost`.
- Удаление - после доставки сразу `RemoveObject`, иначе в `pendingDelete`
  (кап `maxPendingDeletes = 4096`), повторяет `deleteLoop`. Устаревшая история
  никогда не удаляется синхронно на старте.

## 7. Старт

`Start` (`AsyncStart`, не блокирует сборку):

1. закрывает idle S3-соединения;
2. берёт слот `retry.Gate` (ключ `silo/<endpoint>/<bucket>[/<user>]`);
3. `ensureBucket` в бюджете `bucketTimeout = 5 s`;
4. второй слот гейта на `initializeReadCursor` в `cursorInitTimeout = 5 s`.

Ошибка курсора только логируется: `pollOnce` повторит init. Причина гейта:
bootstrap - это три HTTP/1-запроса к одному эндпоинту (три рукопожатия), и на
холодном старте именно они не должны идти пачкой. Здоровый поллинг слот не
берёт - только ретраи в error-состоянии.

`Pipe.Stop` **не** закрывает общий пул `minio.Client`: он кэшируется по
(endpoint, ключи, uTLS-профиль), `maxSharedStores = 64`. Иначе N пользователей
multiuser-exit платили бы N TLS-рукопожатий.

## 8. Что видит наблюдатель

Обычный S3-клиент над `stealth.Session.SDKTransport`:

- uTLS HTTP/1.1 с браузерным UA;
- UA-подстроки `minio-go` подавлены;
- `DisableCompression` + принудительный `Accept-Encoding: identity` - minio-go
  сам разбирает S3 XML и не умеет gzip;
- SigV4 (`credentials.NewStaticV4`).

Caddy-гард на relay-ноде:

- проксирует только `Authorization: AWS4-HMAC-SHA256 Credential=<access_key>/*`;
- `header_up Accept-Encoding identity`;
- `/minio`, `/minio/*` -> `404`;
- всё остальное -> `404`-страница с `ETag "silo-decoy-v1"` или `304`.

MinIO запускается `MINIO_BROWSER=off`, публикуется только на
`127.0.0.1:<port>`.

## 9. Шифрование

`Pipe` оборачивается ровно один раз:

- клиент - `WrapClientPipe(pipe, password, userID)`;
- одиночный сервер - `WrapServerPipe`;
- multiuser - `WrapServerPipe{RequireHandshake: true, ResolvePassword}`.

Пустой пароль - жёсткая ошибка (`silo: encryption_password is required`),
fail-closed. Ключ - `Settings.EncryptionPassword`, иначе legacy
`cfg.encryption_password`; per-user - `auth.NewRegistryPasswordResolver`.

## 10. Инварианты

- Объект - `len u32 || msg`, без своего заголовка и magic.
- Порядок - по ключу, голова чтения монотонна (`StartAfter`).
- `poll_interval_ms < 100` поднимается до 100, не отвергается.
- История длиннее 16 объектов не переигрывается на старте.
- Потеря объекта восстанавливается уровнем выше, не silo.
- Три ошибки подряд -> `Degraded()`, `bond` убирает трубу из ротации.
- Пустой `encryption_password` - ошибка сборки.
- Общий пул minio переживает `Stop`.
