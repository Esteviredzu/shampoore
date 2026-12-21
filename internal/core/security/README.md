# Шифрование канала (SPV2 / SPV3)

`SecurePipe` - единственный слой шифрования в проекте. Он оборачивает
`transport.Pipe` (непрозрачные сообщения) и превращает его в аутентифицированный
канал XChaCha20-Poly1305. Накладывается **ровно один раз** на каждый
атомарный транспорт.

```
TUN1-кадры -> SecurePipe (SPV2 data / SPV3 prelude) -> транспорт -> провод
```

`bond` и `flowmux` - агрегаторы: их субфлоу уже зашифрованы, второй `SecurePipe`
не накладывается.

## Ключ

- Per-user: `encryption_password` из `UserRegistry` подписки.
- Fallback - `encryption_password` инбаунда/маршрута.
- `user_id` без ключа отклоняется **до** bootstrap: сборка возвращает
  `ErrClientKeyRequired`/`app: client identity ... requires encryption_password`.
- Мультиюзер-exit (`RequireHandshake`) не даёт активировать `DefaultPassword`:
  пока SPV3 не сошёлся, ни один кадр не проходит.
Ключ выводится из пароля и соли: `DeriveKeyWithSalt(password, salt, info)`.
`info` = `"client"`/`"server"` - направления получают разные ключи, поэтому
ключ отправки одной стороны не открывает её приём.

## Кадр SPV2 (данные)

Заголовок 30 байт, затем шифртекст + тег:

```
 0    4   5       6           22            30
 +----+---+--------+-----------+-------------+------------------+
 |SPV2|ver|  type  | salt (16B)| seq (u64)   | ciphertext+tag16 |
 +----+---+--------+-----------+-------------+------------------+
```

- `magic` = `SPV2`, `ver` = 2, `type` = 1 (data).
- `salt` - 16 байт, соль текущего `cipherState`.
- `seq` - монотонный номер кадра, big-endian u64. Nonce - 24 байта: 16 нулей +
  `seq` в последних 8.
- Тег Poly1305 - 16 байт. Весь заголовок идёт как associated data: подмена
  salt/seq ломает проверку.

Предел открытого текста: `inner.MaxMessageSize() - 30 - 16`.

## SPV3 (prelude пользователя)

Первый кадр клиента при наличии `user_id` - не данные, а рукопожатие:

```
SPV3 | ver | userLen u16 | user_id | nonce(16) | HMAC-SHA256(32)
```

- HMAC считается по всему блоку до MAC, ключ =
  `DeriveKeyWithSalt(password, nonce, "shampoore-auth")`.
- Предел `user_id` - 128 байт.
- Сервер проверяет MAC, находит пароль по `user_id`
  (`ResolvePassword` поверх `UserRegistry`), активирует ключ и только потом
  принимает SPV2-кадры. Неверный ключ -> `ErrAuthentication`.

`handshakeRetryInterval = 500 ms`: клиент шлёт prelude повторно, пока не
получит входящий кадр. Отправка сериализована `handshakeMu`, а `handshakeDue()`
перепроверяется уже под ним - иначе `handshakeLoop` и первый `SendMessage`
одновременно слали бы два prelude (`bond`-клиент выдавал ровно так два SPV3).

## Ротация соли

`SecurePipe` держит immutable `cipherState{salt, key, aead}`:

- отправка - в `atomic.Pointer[cipherState]`;
- приём - под `recvMu`, с ротацией при приходе новой соли и кэшем до
  `maxRetiredSalts = 256` старых солей (поздно пришедшие кадры старой соли
  ещё открываются).

`chacha20poly1305.NewX` не создаётся на каждый кадр: заголовок пишется в тот же
буфер, nonce - стековый `[NonceSize]byte`, копии ключей и соли убраны.

## ResetSession

Смена пира (например, exit переподключился к комнате `livekit` под новым
`server-<id>`) требует нового ключа, иначе новый сервер отбросит старые кадры.
`ResetSession`:

- гасит `handshakeAck`;
- ретайрит текущую соль и выдаёт новую;
- перезапускает retry-loop prelude.

Без сброса новый сервер отвечает `secure-pipe: user handshake is required`, и
туннель стоит до watchdog'а.

## FEC

`FECPipe` - опциональная обёртка над `SecurePipe` (Reed-Solomon,
`dataShards + parityShards <= 256`):

- сообщение >= `fecBypassThreshold = 100 B` режется на шарды;
- шард: `type 0x01 | seq u32 | index u8 | total u8 | data`, заголовок 7 байт;
- короткое сообщение уходит как `type 0x00` (raw), без кодирования;
- приём собирает группу по `seq`, декодирует при наборе `dataShards` шардов,
  TTL группы 10 s, лимит 256 групп.

В дереве FEC выключен по умолчанию (`fec_enabled=false` у обоих telemost-профилей);
включён он только в `kcp`-пути, если профиль явно попросил.

## Инварианты

- Пустой ключ - WARN и канал без шифрования только в legacy-пути; production-
  обёртки `WrapClientPipe`/`WrapServerPipe` не выставляют `DefaultPassword`.
- `RequireHandshake`-сервер не активирует ключ до валидного SPV3. Кадр, пришедший
  раньше прелюдии, не рвёт сессию: он отбрасывается, `ReceiveMessage` отдаёт
  `ErrHandshakeRequired` (он же `transport.ErrHandshakePending`), и читатель
  повторяет приём. Раньше такой кадр был фатален, и любой реордеринг первого
  кадра (холодный старт, join релея, пересозданная сессия) убивал здоровый туннель.
- Клиент периодически повторяет прелюдию и после ACK (`handshakeRefreshInterval`,
  30 s): мультиюзер-exit пересоздаёт per-user сессию при ротации ключа, ресете
  транспорта или reconcile, и новая труба прелюдии не видела, а клиент со
  «залипшим» ACK больше её не присылал.
- Заголовок SPV2 - associated data; подмена salt или seq ломает AEAD.
- Ключи направлений разные (`client`/`server`).
- Один `SecurePipe` на транспорт: агрегаторы не шифруют повторно.
