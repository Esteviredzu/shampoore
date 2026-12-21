# sws - профиль транспорта поверх engine/sws

Транспорт `sws` в панели и в ссылке. Здесь нет механики канала: кадры `SWFT`,
конверт, батчинг, паддинг, liveness, ротация и серверная половина (релей)
описаны в `internal/transport/engine/sws/README.md`.

Этот пакет отвечает за три вещи:

- **дескриптор** - имя, поля формы, секреты, engine-метка, capabilities;
- **профиль трафика** - привязка к `ws-shape.json` и advanced-полям
  `shape_*`, которые переопределяют размеры, окно батча и rate;
- **relay-asset и decoy** - Caddy/compose для входной ноды и встроенный
  сайт-заглушка `decoys/sws`.

```
transport/sws/
|-- register.go             дескриптор, поля, секреты, FinalizeRoute
|-- build.go                RegisterClientBuilders / RegisterServerBuilders
|-- relay.go                RelayAsset, DefaultDecoy -> decoys/sws
`-- relay_compose.yml.tmpl  compose входной ноды
```

## 1. Дескриптор

| что | значение |
| :--- | :--- |
| Kind | `sws` |
| Engine | `sws` (метка движка, см. `engine/sws`) |
| DomainField | `server_url` |
| DefaultScheme | `wss` |
| DefaultRelay | `true` |
| Secret | `sws_password` (автогенерируется) |

Поля формы: `server_url`, `room` (дефолт `tunnel-1`), `sws_password`,
`batch`, `padding`, `allow_insecure_ws`, `utls_profile` и восемь
advanced-полей `shape_*`. `user_id` и `multiuser` - internal, панель ими
управляет сама и на устройство не отдаёт.

## 2. Профиль трафика

Значения по умолчанию приходят из `internal/transport/engine/sws/ws-shape.json`. Профиль не
меняет механику, он задаёт только числа:

| advanced-поле | что переопределяет |
| :--- | :--- |
| `shape_batch_window_ms` | окно батча |
| `shape_batch_jitter_ms` | джиттер окна |
| `shape_batch_max_bytes` | порог флаша |
| `shape_pad_min_total_bytes` | целевой размер паддинга |
| `shape_pad_max_extra_bytes` | разброс паддинга |
| `shape_ping_interval_ms` | интервал keepalive |
| `shape_read_idle_ms` | read-idle, но не ниже quiet-link floor |
| `shape_max_rate_kbps` | потолок uplink |

`ApplyShapeOverrides` и `DefaultShape` живут в движке: он единственный, кто
читает получившиеся таймеры. Профиль только передаёт значения.

## 3. Комната и multiuser

`room` - базовое имя комнаты. `FinalizeRoute`:

- без явной `room` берёт namespace маршрута (`route-<id>`);
- для subflow `multi` добавляет `-m<parent>-<child>`;
- нормализует `server_url`.

В multiuser-режиме движок открывает по комнате на пользователя:
`<room>-<user_id>`. Профиль лишь передаёт `users` и `multiuser` в
`engine.Config`.

## 4. Relay и decoy

`relayProvider` описывает входную ноду:

| параметр | значение |
| :--- | :--- |
| `RelayUpstream` | `relay:8787` |
| `RelaySecrets` | `sws_password` |
| `RelayPortSpan` | 1 |
| `RelaySignalPortIndex` | 0 |

`SupportsDecoy = true`, `DefaultDecoy()` отдаёт `decoys.Site("sws")` -
встроенный сайт. Caddy у sws не имеет отдельного HTTP-гарда: сайт и туннель
делят `/ws/stream`, гард живёт в самом релее.

## 5. Инварианты

- Дескриптор не регистрирует движок и не содержит механики канала.
- `shape_*` не меняет формат кадра и не опускает quiet-link floor.
- `sws_password` автогенерируется и не уходит на устройство иначе как в ссылке.
- `DefaultDecoy` обязателен: без него домен отвечает сгенерированным 404.
