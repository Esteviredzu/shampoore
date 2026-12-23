# Как написать и подключить свой транспорт в shampoore

Этот гайд рассчитан на стороннего разработчика: после прочтения одного файла
должно быть понятно, как добавить транспорт, чтобы он автоматически появился в
панели, провижинере, `multi` (`flowmux` / `bond`) и в ссылках `shampoore://`.

Главный принцип: **панель, `panelstore`, `routeplan`, провижинер и CLI не знают
имён транспортов**. Они работают только через `app.Descriptor`, `app.Capabilities`
и поля `Descriptor.Fields`.

Два уровня, которые нельзя смешивать:

| Уровень | Что описывает | Где живёт |
| :--- | :--- | :--- |
| **Движок (engine)** | механику канала: framing, паддинг, батчинг, backpressure, реконнект, ротацию, восстановление потерянных кадров | `internal/transport/engine/<id>` + реализующий пакет (`httpstream`, `sws`, `meet`) |
| **Транспорт** | профиль трафика (размеры, тайминги, `ws-shape`/`MimicProfile`), decoy-сайт, секреты, поля формы, линк-кодек | `internal/transport/<kind>` + `decoys/<kind>` |

Движок никогда не знает, как выглядит конкретный сервис. Транспорт никогда не
переписывает механику канала. Поэтому:

- `shttps` / `Shampoore HTTPS` (`engine: "shttps"`) - механика пары
  "долгий GET + серия POST"; профиль Jellyfin (пути, заголовки, Range-план,
  `204`-ответ, паддинг POST) живёт в `internal/transport/jellyfin`, а
  decoy-поведение - в стабах того же пакета.
- `sws` / `Shampoore WebSocket` (`engine: "sws"`) - механика WebSocket:
  кадры `SWFT`, паддинг, батчинг, ротация сессии. Профиль трафика
  (`ws-shape.json`: размеры кадров, каденция, пиковый rate) и decoy-сайт
  `decoys/sws` принадлежат транспорту `internal/transport/sws`.
- `meet` (`engine: "meet"`) - механика конференц-медиа; два telemost-профиля
  различаются только `Carrier` и `KCPDefaults`.

Практическое следствие: если два транспорта делят канал, они делят движок, но
**не** делят профиль трафика и **не** делят decoy-сайт. Менять размеры,
тайминги и форму потока должен только тот транспорт, чей сайт с этим потоком
соседствует.

---

## Карта протоколов

Что именно едет по проводу на каждом уровне. Подробности - в README рядом с
кодом.

### Универсальные слои

| Слой | Формат | Документ |
| :--- | :--- | :--- |
| Мультиплексор потоков | `TUN1`, заголовок 30 B, 9 типов кадров | [../multiplexing/README.md](../multiplexing/README.md) |
| Шифрование | `SPV2` data + `SPV3` prelude, XChaCha20-Poly1305 | [../core/security/README.md](../core/security/README.md) |
| Надёжная доставка | `RSB2` (свой) и KCP (`xtaci/kcp-go`) | [../core/reliability/README.md](../core/reliability/README.md) |
| Агрегация каналов | `bond` (`BP01`) и `flowmux` (без своего формата) | [../multipipe/README.md](../multipipe/README.md) |

### Движки и транспорты

| kind | Движок | Свой формат доставки | Документ |
| :--- | :--- | :--- | :--- |
| `sws` | `sws` - Shampoore WebSocket | `SWFT` (12 B) в JSON-конверте; серверная половина - релей | [engine/sws/README.md](engine/sws/README.md) + [sws/README.md](sws/README.md) |
| `jellyfin` | `shttps` - Shampoore HTTPS | `HST1` (52 B) | [jellyfin/README.md](jellyfin/README.md) |
| `livekit_datachannel` | `rtc` - WebRTC datachannel | нет своего: SCTP `_reliable` | [livekit_datachannel/README.md](livekit_datachannel/README.md) |
| `silo` | `sobj` - Secure object storage | записи `len u32 || payload` в объекте S3 | [silo/README.md](silo/README.md) + [../provider/s3/README.md](../provider/s3/README.md) |
| `vks3` | `sobj` - Secure object storage | то же (SaaS: бакет VK Cloud, без Relay) | [vks3/README.md](vks3/README.md) + [../provider/s3/README.md](../provider/s3/README.md) |
| `yandex` | `board` - Collaborative board | `RSB2` в `_attributes_.value` | [yandex/README.md](yandex/README.md) |
| `yandex_telemost_raw` | `meet` - Conference media | pseudo-VP8 + KCP | [yandex_telemost_raw/README.md](yandex_telemost_raw/README.md) |
| `yandex_telemost_squares` | `meet` | пиксельная сетка + KCP | [yandex_telemost_squares/README.md](yandex_telemost_squares/README.md) |
| `multi` | - | `bond`/`flowmux` | [../multipipe/README.md](../multipipe/README.md) |

Движок `shttps` (механика пары "долгий GET + POST") описан в
[engine/shttps/README.md](engine/shttps/README.md); сам `jellyfin` - только
профиль над ним. Движок `sws` (SWFT, конверт, релей) - в
[engine/sws/README.md](engine/sws/README.md); профиль - в [sws/README.md](sws/README.md).

---

## 0. Быстрый путь: HTTPS-мимикрия

Если ваш транспорт - это "HTTPS-трафик, который выглядит как чужой сервис"
(Jellyfin сегодня, Navidrome/Nextcloud завтра), вам **не** нужен собственный
клиент, exit, multiuser-сервер, broker, sidecar и link codec. Всё это уже есть в
`internal/transport/engine/shttps/mimic`; профиль - это один `mimic.Spec`:

```go
// internal/transport/navidrome/register.go
package navidrome

import (
	_ "embed"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/httpstream"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/mimic"
)

//go:embed relay_compose.yml.tmpl
var relayCompose string

func init() {
	if err := mimic.Register(mimic.Spec{
		Kind:        "navidrome",
		DisplayName: "Navidrome",
		Engine:      shttps.Kind,
		SecretKey:   "navidrome_secret", // ключ в панели/relay
		SecretField: "secret",           // ключ в transport JSON и ссылке
		SecretLabel: "Navidrome Session Secret",
		DomainField: "url", DefaultScheme: "https",
		Profile: httpstream.MimicProfile{
			Name: "navidrome",
			DownlinkSpecs: []httpstream.RequestSpec{{Method: "GET", Paths: []string{"/rest/stream/{id}"}}},
			UplinkSpecs:   []httpstream.RequestSpec{{Method: "POST", Paths: []string{"/rest/scrobble"}}},
			// ... остальные параметры профиля
		},
		Fallback: func(upstream string, logger logging.ContextLogger) http.Handler {
			return mimic.ProxyHandler(upstream, logger, nil)
		},
		DefaultUpstreamURL:  "http://navidrome:4533",
		DefaultBrokerListen: ":8097",
		SidecarUpstream:     "http://%s:4533",
		RelayUpstream:        "navidrome-broker:8097",
		RelayUpstreamPattern: "%s-broker:8097",
		RelayPortSpan:        2,
		RelaySignalPortIndex: 1,
		RelayCompose:         relayCompose,
	}); err != nil {
		panic(err)
	}
}
```

Плюс регистрация в composition roots (см. "Шаг 2"). Всё остальное (подпись
секретов, `shampoore://`, t64, relay-композа, sidecar-флаги, поля формы,
multiuser, bond/flowmux) появляется само.

Если профилю нужен свой decoy-сайт, положите файлы в `decoys/<kind>/`,
добавьте каталог в `//go:embed` внутри `decoys/embed.go` и верните
`decoys.Site("<kind>")` из `DefaultDecoy()` relay-провайдера (см. раздел
"Decoy-сайт").

Правила, которые стоит помнить:

- `Kind` никогда не переименовывается: он в БД, ссылках и `t64`.
- `SecretKey` - ключ в хранилище/panel/relay; `SecretField` - ключ в transport
  JSON и ссылке. Они могут совпадать, но для совместимости со старыми
  конфигами `jellyfin` держит `jellyfin_secret` / `secret`.
- `RelayUpstream` обязан быть `host:port` (из него выводится базовый порт
  инстанса), а шаблон имени инстанса - в `RelayUpstreamPattern`.
- Ничего из `internal/app`, `panel`, `panelstore`, `routeplan`, `provisioner`
  править не нужно.

## 0.05. Движки: где лежит низкий уровень

`internal/transport/engine/<id>` - дом низкоуровневого канала. Каталог здесь
есть только у движка с переиспользуемым кодом:

| каталог | движок | код |
| :--- | :--- | :--- |
| `engine/shttps` | `shttps` | `httpstream` (кадры HST1) + `mimic` (host профилей) |
| `engine/sws` | `sws` | транспорт `SWFT` + `relay` (серверная половина) |
| `engine/meet` | `meet` | конференц-медиа, KCP, сигнализация |
| `engine/sobj` | `sobj` | метка движка; механика — `internal/provider/s3` |

Движки `board` и `rtc` - это метки канала для панели и статусов: их канал
используется одним транспортом, поэтому отдельного пакета нет, код живёт в
`yandex` и `livekit_datachannel`. `sobj` вынесен в `engine/sobj`, потому что
механику делят несколько S3-транспортов: метка и регистрация движка лежат там,
а реализация - в `internal/provider/s3`. Пустой каталог-заглушка в `engine/`
запрещён: `TestEveryEngineHasAPackage` требует, чтобы любой каталог там был
настоящим движком с кодом.

Правила:

- движок **не** регистрирует `app.Descriptor` (транспорт) и не попадает в
  `internal/transport/all`; он регистрирует только `EngineDescriptor`
  (`app.RegisterEngine`) - метку канала для панели и статусов;
- метаданные движка объявляет транспорт через `Descriptor.Engine`, а сам
  пакет `engine/<id>` - стабильная точка импорта его кода.

Готовые примеры:

- `engine/meet` - полноценный мультипрофильный движок: два telemost-транспорта
  различаются только `Carrier` и `KCPDefaults`, а signaling, KCP-обёртка,
  телеметрия и серверный `SingleSessionServer` живут в движке.
- `engine/shttps` - движок HTTPS-мимикрии: импорт пакета регистрирует
  дескриптор `shttps` / `Shampoore HTTPS (shttps)`, а `shttps.Kind` - строковая
  константа, которой пользуются профили. Сам код пары запросов лежит в
  `internal/transport/engine/shttps/httpstream`, host - в `engine/shttps/mimic`, профили - в `jellyfin`.
- `engine/sws` - движок WebSocket (`sws` / `Shampoore WebSocket (sws)`):
  транспорт `SWFT`, конверт, батчинг, паддинг, ротация и `relay` с комнатами
  и hello. Профиль (дескриптор, `ws-shape.json`, decoy-сайт) - в
  `internal/transport/sws`.
- `engine/sobj` - движок объектного канала: `Kind` и регистрация движка, а
  сама механика (батчинг в объекты, параллельные PUT/GET с reorder-буфером,
  batch-удаление с TTL/квотой, AIMD-поллинг, uTLS-отпечаток) - в
  `internal/provider/s3`. `silo` и будущие S3-транспорты (`vks3`, `begets3`,
  `s3`) задают только layout ключей, размеры/тайминги и дефолты формы трафика,
  поэтому два транспорта на одном движке не навязывают друг другу одну форму
  потока. См. [../provider/s3/README.md](../provider/s3/README.md).

Правило разделения: если ваш профиль меняет **размеры, тайминги или форму
потока**, это транспорт, а не движок. Если он меняет **как именно байты едут
по каналу** (framing, окно, восстановление потерь), это движок.

## 0.1. Мультиюзер-режим: ничего не пишите сами

Если единица работы вашего транспорта - "одна сессия на активного
пользователя" (`sws`, `silo`, любой профиль `mimic`), не копируйте
reconcile-цикл. `internal/transport/muserserver` уже умеет:

- подписку на `auth.UserRegistry` (старт/стоп/рестарт при смене ключа);
- jitter-retry с backoff;
- SPV3-агрегатор (`SetTransportSink`) и собственный `tunnel.New`, если
  агрегатора нет;
- телеметрию (`WalkLayers`: один `mux`-слой + `pipe` на пользователя).

Ваш пакет пишет только `Dial`:

```go
srv := muserserver.New(muserserver.Spec{
	Name:     "my_transport",
	Registry: registry,
	Mux:      tunnel.Config{FlushThreshold: 12000, FlushInterval: 20 * time.Millisecond},
	Key: func(fallback, userID string) (string, error) {
		return auth.NewRegistryPasswordResolver(registry, fallback)(userID)
	},
	Dial: func(ctx context.Context, sess muserserver.UserSession) (transport.Transport, error) {
		// sess.Key и sess.ResolvePassword уже разрешены из реестра.
		tr := newTransport(cfg, logger)
		return security.WrapServerTransport(tr, security.ServerWrapOptions{
			Password: sess.Key, UserID: sess.UserID,
			ResolvePassword: sess.ResolvePassword, RequireHandshake: true,
		}, logger)
	},
}, logger)
```

Исключение - WebRTC: у таких транспортов единица работы это комната с
remote-участниками, поэтому `livekit` держит собственный `MultiServer`.

## 1. Plug-and-Play: пакет плюс composition roots

### Шаг 1. Создайте пакет

```
internal/transport/my_transport/
|-- register.go        # init() + app.RegisterDescriptor (метаданные, поля, Caps)
|-- build.go           # RegisterClientBuilders / RegisterServerBuilders
|-- transport.go       # реализация transport.Transport / transport.Pipe
|-- config.go          # JSON-конфиг и валидация
|-- url.go             # LinkCodec для shampoore://
|-- relay.go           # только если Caps.Relay != nil
|-- sidecar.go         # только если нужен демон рядом с relay
`-- relay_compose.yml.tmpl
```

Пакет импортирует `internal/app`, `internal/capability`, `internal/transport`,
`internal/logging`, `internal/auth` и, при необходимости,
`internal/core/security`, `internal/multiplexing/tunnel`. Если механика уже
есть, импортируйте движок (`engine/shttps`, `engine/meet`) или готовый хост
(`mimic`, `muserserver`), а не копируйте её.

### Шаг 2. Подключите транспорт в composition roots

Сборка разделена по ролям, чтобы панель и relay не линковали реализации.
Нужны до четырёх правок - по одной на роль, которую транспорт поддерживает:

```go
// internal/transport/all/metadata/metadata.go - дескрипторы (панель, CLI, mobile)
import _ "github.com/Esteviredzu/shampoore/internal/transport/my_transport"

// internal/transport/all/client/client.go - клиентские билдеры
import "github.com/Esteviredzu/shampoore/internal/transport/my_transport"
func init() { my_transport.RegisterClientBuilders() }

// internal/transport/all/server/server.go - серверные билдеры (exit)
import "github.com/Esteviredzu/shampoore/internal/transport/my_transport"
func init() { my_transport.RegisterServerBuilders() }

// internal/transport/all/relay/relay.go - sidecar-демоны relay (если есть)
import "github.com/Esteviredzu/shampoore/internal/transport/my_transport"
func init() { my_transport.RegisterRelaySidecars() }
```

`internal/transport/all/all.go` (оба набора сразу) импортирует `all/client` и
`all/server` и используется только тестами; blank-import туда ничего не
добавляет.

Почему билдеры, а не `Descriptor.Build`: реестр `app.RegisterBuilder(kind, role,
fn)` позволяет линкеру выбросить реализацию из бинаря, которому она не нужна.
`Descriptor.Build` остаётся escape hatch для тестов и внешних плагинов; у
in-tree транспортов он **всегда** `nil`, а `TestRegisteredDescriptorsHaveConsistentCapabilities`
требует зарегистрированный билдер для обеих ролей.

После этого:

- `app.AllDescriptors()` отдаёт ваш дескриптор;
- панель рисует транспорт в форме узла/маршрута;
- `panelstore` валидирует его через `app.Descriptor.Validate`;
- `routeplan` собирает client/exit/multi конфиги;
- провижинер вызывает ваши `Caps.Relay` / `Caps.Server` билдеры;
- `internal/architecture` проверяет, что concrete-импортов в ядре нет.

Никакие `switch kind`, списки транспортов в UI или правки `panel`/`provisioner`
не нужны.

---

## 2. Контракты и интерфейсы

### 2.1. `transport.Transport`

Базовый интерфейс для одного дуплексного канала:

```go
type Transport interface {
    Start(ctx context.Context) error
    Stop(ctx context.Context) error
    Send(ctx context.Context, data []byte) error
    Receive(ctx context.Context) ([]byte, error)

    MaxMessageSize() int
    BytesDelivered() int64
    BytesAcked() int64
}
```

Требования:

- `Send`/`Receive` должны быть конкурентно-безопасными;
- `Receive` обязан уважать `ctx` и возвращать `transport.ErrTransportReset`
  при смене/сбросе сессии;
- `Stop` обязан освобождать горутины и сетевые ресурсы;
- `MaxMessageSize` должен отражать реальный лимит кадра транспорта.

### 2.2. `transport.Pipe`

Альтернатива для объектных/асинхронных транспортов (S3, очереди, сообщения):

```go
type Pipe interface {
    Start(ctx context.Context) error
    Stop(ctx context.Context) error

    SendMessage(ctx context.Context, data []byte, key string) error
    ReceiveMessage(ctx context.Context) ([]byte, error)
    DeleteMessage(ctx context.Context, key string) error

    SessionID() string
    MaxMessageSize() int
}
```

`BuildRuntime` работает только с `BuildResult.Transport`; адаптер
`Pipe -> Transport` пишется внутри транспортного пакета (как в `silo` или
`provider/livekit`).
### 2.3. `app.SessionServer` и `app.SingleSessionServer`

Если транспорту нужен серверный режим, верните из `Build` один из вариантов:

```go
type SessionServer interface {
    Start(ctx context.Context) error
    Stop(ctx context.Context) error
    SetSessionHandler(app.SessionHandler)
}

type AggregableSession interface {
    SessionServer
    SetTransportSink(app.SessionTransportSink)
}
```

- `SessionServer` нужен для multiuser-режима и для `multi`.
- `AggregableSession` нужен для `bond`: `bond.Server` забирает транспорт через
  `SetTransportSink`.
- Для транспорта с одним общим внешним каналом (SaaS) используйте готовый
  `app.SingleSessionServer`:

```go
srv := app.NewSingleSessionServer(
    tr, logger,
    tunnel.Config{FlushThreshold: 12000, FlushInterval: 20 * time.Millisecond},
    registry, userIDs,
)
return &app.BuildResult{
    SessionServer: srv,
    UserRegistry:  registry,
    BypassHosts:   bypass,
}, nil
```

`SingleSessionServer` сам поднимает `tunnel`, авторизует HELLO через
`auth.UserRegistry` и умеет отдавать транспорт в `bond`.

### 2.4. `app.Descriptor`

```go
type Descriptor struct {
    Kind        string
    DisplayName string
    Description string

    Fields []Field

    DomainField   string   // JSON key holding the route domain
    DefaultScheme string   // "wss" / "https"

    Caps Capabilities

    DecodeURL func(url.Values) (json.RawMessage, error)
    EncodeURL func(json.RawMessage, url.Values) error
    Validate  func(json.RawMessage) error

    // Called with the merged route transport on both client and exit.
    FinalizeRoute func(ctx RouteContext, raw json.RawMessage) (json.RawMessage, error)
    // Called when the panel saves a route (normalizing user input).
    NormalizeRouteTransport func(raw json.RawMessage) (json.RawMessage, error)
    // Called when projecting the transport into shampoore:// / t64.
    ClientTransport func(raw json.RawMessage) (json.RawMessage, error)
    // Used to reject two subflows that share one upstream channel.
    ChannelKey func(raw json.RawMessage) string

    Defaults Values

    Aliases      []string
    DefaultRelay bool

    // Legacy fields, kept for compatibility; prefer Caps.
    RelayUpstream string
    RelaySecrets  []string

    // Build is an escape hatch for tests and external plugins. In-tree
    // transports leave it nil and register a per-role builder instead.
    Build Builder
}
```

`Kind` - единственный идентификатор транспорта. Он попадает в:

- `Settings.Type`;
- `shampoore://?type=...`;
- `panelstore.Route.TransportType`;
- `transports[].type` в `multi`.

Сборка вызывается на клиенте и на Exit с ролью `"client"` или `"server"`. Не
хардкодьте роль по имени транспорта - используйте аргумент `role`. В in-tree
транспортах сборку регистрирует `RegisterClientBuilders`/`RegisterServerBuilders`
через `app.RegisterBuilder`, а не поле `Build` (см. "Шаг 2").

Ключевые хуки, которые легко пропустить:

- `DomainField` обязателен для транспорта с `Caps.Relay`: панель и `routeplan`
  берут из него домен маршрута и без него падают с "has no domain".
- `FinalizeRoute` вызывается и для клиента, и для Exit (персональные
  room/namespace/схема). `NormalizeRouteTransport` - только при сохранении
  маршрута. `ClientTransport` - только при выдаче ссылки/`t64`.
- `ChannelKey` нужен транспортам, где несколько subflow могут попасть в один
  внешний канал (конференция, доска, бакет): `panelstore` отвергает дубликаты.


### 2.5. `app.Capabilities`: что включает поведение

```go
type Capabilities struct {
    Client    ClientConfigProvider
    Server    ServerConfigProvider
    Relay     RelayProvider
    Multiuser MultiuserDescriptor
    Link      LinkCodec
    Secrets   SecretProvider
    Multi     MultiComposer
}
```

#### `Caps.Client` - клиентский конфиг

```go
type ClientConfigProvider interface {
    SubscriptionConfig(app.RouteContext) (app.Settings, error)
}
```

Панель и `routeplan` вызывают это для:

- подписки пользователя;
- standalone-ссылки `shampoore://`;
- subflow внутри `multi`.

`app.RouteContext` содержит:

```go
RouteID, RouteName, SubRouteID, SubRouteName
Role, UserID, ExitNodeID
Domain
EncryptionPassword
Secrets map[string]string
Advanced app.Values
Transport json.RawMessage // route.transport_json / transports[].transport
```

Правило: **не игнорируйте `ctx.Transport`**. Это route-специфичные параметры
(SaaS endpoint, hash, conference link и т.п.); они должны мержиться поверх
параметров, полученных из ноды.

#### `Caps.Server` - серверный конфиг Exit

```go
type ServerConfigProvider interface {
    ExitConfig(app.RouteContext) (app.Settings, error)
    ExitSubflowConfig(app.RouteContext) (app.Settings, error)
}
```

- `ExitConfig` - одиночный маршрут;
- `ExitSubflowConfig` - subflow внутри `multi` (по умолчанию может вызывать
  `ExitConfig`).

Серверный конфиг обязан содержать те же секреты/параметры, что клиентский,
иначе стороны не встретятся. Панель вставляет `users` через
`PatchMultiuserUsers`; ваш `Build` должен уметь по ним построить
`auth.UserRegistry`.

#### `Caps.Relay` - self-hosted входной шлюз

`RelayProvider`:

```go
type RelayProvider interface {
    RelayUpstream() string
    RelaySecrets() []string
    RelayAsset(capability.RelayContext) (capability.RelayAsset, error)
    RelayPortSpan() int        // how many ports one instance needs
    RelaySignalPortIndex() int // which port Caddy proxies to
    SupportsDecoy() bool
}
```

- `RelayAsset` возвращает docker-compose-фрагмент, файлы и post-deploy шаги.
- `RelayUpstream()` обязан быть `host:port`; из порта выводится базовый порт
  инстанса. Без `RelayPortSpan`/`RelaySignalPortIndex` multi-instance порты
  наложатся друг на друга.
- `RelaySecrets()` - ключи, которые обязаны быть в секретах Relay-ноды
  (`provisioner` падает, если хотя бы одного нет).
- `SupportsDecoy()` - можно ли включить сайт-приманку (`Caddy`).

#### Decoy-сайт: отдельный модуль, а не часть движка

Сайт-приманка принадлежит транспорту, потому что он задаёт профиль трафика:
decoy-фид должен рисовать тот же поток, что и туннель. Ядро ничего не знает ни
об одном сайте; провижинер просто копирует файлы.

1. Положите статику в `decoys/<kind>/` (`index.html` + ассеты). Никаких
   `README.md`, `ws-shape.json` и метаданных репозитория: каталог монтируется в
   веб-корень как есть, и всё, что в нём лежит, публично.
2. Добавьте каталог в `//go:embed` в `decoys/embed.go`:
   `//go:embed all:livekit all:sws all:<kind>`.
3. Реализуйте `capability.DecoyProvider` на relay-провайдере:

```go
func (relayProvider) DefaultDecoy() fs.FS { return decoys.Site("my_transport") }
```

4. Отдайте в маршруте необязательное поле с `Role: app.RoleDecoyRepo`. Если
   админ задал свой репозиторий, `provisioner.decoyFiles` скачает его вместо
   встроенного сайта; пустой репозиторий = встроенный сайт.

Что происходит дальше: `provisioner.builtinDecoyFiles` обходит `fs.FS` и
кладёт файлы в `decoy/<service>/`, Caddy монтирует каталог, а relay (если
транспорт использует `internal/transport/engine/sws/relay`) отдаёт их на любой неизвестный путь.
Сайт не должен обращаться к внутренним файлам профиля: он рисует поток
`/ws/stream` и не скачивает `ws-shape.json` (этот путь отдаётся как обычный
404).

Профиль трафика живёт рядом с сайтом и туннелем, а не в движке: для `sws` это
`internal/transport/engine/sws/ws-shape.json` (размеры кадров, паддинг, каденция, rate), для
`shttps` - `httpstream.MimicProfile` в пакете профиля (пути, заголовки, Range,
пады, тайминги). Движок обязан соблюдать любой профиль, но не выбирать его.

`RelayAsset`:

```go
type RelayAsset struct {
    Name, Upstream, LocalUpstream string
    Compose []byte
    Files   []Asset
    Steps   []NodeStep

    // Optional: gate the upstream behind a header/path rule on the relay edge.
    HTTP *RelayHTTPGuard
}

type RelayHTTPGuard struct {
    AuthHeader  string   // e.g. "Authorization"
    AuthPattern string   // e.g. "AWS4-HMAC-SHA256 Credential=<key>/*"
    BlockPaths  []string // e.g. ["/minio/*", "/minio"]
    ETag        string   // decoy cache validator
}
```

`HTTP` заменил прежние вендор-специфичные `MinIO`/`AccessKey`: общий
`Caddyfile.tmpl` рендерит `header <AuthHeader> "<AuthPattern>"`, `not path ...`
и `ETag` из дескриптора, так что новый объектный транспорт не правит шаблон.

#### `Caps.Relay` + sidecar-демоны

Если транспорту нужен вспомогательный демон рядом с relay (брокер, прокси),
реализуйте опциональный интерфейс:

```go
type RelaySidecarProvider interface {
    RelaySidecars() []capability.RelaySidecar
}

type RelaySidecar struct {
    Name    string
    Options []string  // CLI flag / env keys, e.g. "mybroker-listen"
    Enabled func(capability.SidecarEnv) bool
    Start   func(ctx context.Context, env capability.SidecarEnv) (capability.SidecarStop, error)
}
```

`cmd/shampoore-relay` импортирует только `_ "internal/transport/all"`, через
`app.AllRelaySidecars()` регистрирует по одному флагу на каждый `Options`-ключ
(и environment-переменную `SHAMPOORE_RELAY_<KEY>`) и запускает демоны. Имя
транспорта в relay-бинаре не встречается.

Если `Caps.Relay == nil`, панель автоматически считает транспорт внешним
(SaaS): `supports_relay=false`, селект Relay скрыт, `relay_node_id` запрещён,
а endpoint берётся из `transport_json`.

Если `Caps.Relay != nil`, Relay-нода обязательна. Разрешается выбрать сам Exit,
если у него есть роль Relay. Провижинер развернёт relay-ассеты только для
транспортов активных маршрутов этой ноды.

#### `Caps.Multiuser` - пользователи и лимиты

```go
type MultiuserDescriptor interface {
    SupportsMultiuser() bool
    PatchUsers(json.RawMessage, []auth.UserSpec) (json.RawMessage, bool, error)
}
```

Готовый `app.MultiuserConfig{}` патчит поле `users` в JSON-транспорте, если там
есть `"multiuser": true` (ключ берётся из `Field.Role == RoleMultiuser`).
Node-agent вызывает `PatchUsers` каждые 2 секунды, поэтому лимиты, срок, трафик
и `active_user_ids` применяются без redeploy.

Серверный `Build` должен:

1. разобрать `users`;
2. собрать `auth.UserRegistry`;
3. вернуть `BuildResult.UserRegistry`;
4. для `Caps.Multiuser` использовать этот registry в tunnel/session server.

#### Обязательные подсистемы: `SecurePipe`, `idle`, `stealth`

Это не `Caps`, но транспорт обязан их соблюдать, иначе он "тихо" не работает.

**`SecurePipe` / SPV3.** Транспорт шифрует канал ровно один раз:

```go
// клиент
secured, err := security.WrapClientTransport(tr, s.EncryptionPassword, userID, logger)
// multiuser-сервер
resolver := auth.NewRegistryPasswordResolver(registry, s.EncryptionPassword)
secured, err := security.WrapServerTransport(tr, security.ServerWrapOptions{
    Password:         s.EncryptionPassword,
    UserID:           cfg.UserID,
    ResolvePassword:  resolver,
    RequireHandshake: len(cfg.Users) > 0, // SPV3: не слать SPV2 до handshake
}, logger)
```

Для `transport.Pipe` есть `WrapClientPipe`/`WrapServerPipe`. `bond`/`flowmux`
второй `SecurePipe` не добавляют. `BuildRuntime` отклоняет клиент с `user_id`
без `encryption_password` ещё до bootstrap.

**`internal/idle`.** Единый процесс-wide контроллер простоя; в транспорте:

```go
idle.Observe(sentBytes, recvBytes)            // в Send/Receive, lock-free
switch idle.CurrentState() {                   // растянуть ping/poll/ACK
case idle.Idle:     interval = idleInterval
case idle.DeepIdle: interval = deepIdleInterval
}
changes := idle.Current().Changes()            // перезапустить таймер при смене
```

Без `Observe` и `Changes()` транспорт будет будить радио/CPU в `DeepIdle`;
`idle.CurrentState()/Current()` всегда доступны, `Install` уже сделан клиентом.

**`net/stealth`.** Для TLS/HTTP-фингерпринта:

```go
sess := stealth.NewSession(stealth.SessionConfig{Profile: profile, Screen: &screen})
client := sess.HTTPClient(stealth.HTTPClientOptions{})
dialer := sess.WSDialer(stealth.WSOptions{HandshakeTimeout: 10 * time.Second})
tr := sess.SDKTransport(base, stealth.SDKTransportOptions{UserAgent: sess.Meta().UserAgent})
```

Для серверных HTTP-фасадов (active probing) - `stealth.NewServerGuard`:
decoy HTML/JSON, `ETag`/`Last-Modified`, allow-list upgrade-путей.

#### `Caps.Link` - `shampoore://`

```go
type LinkCodec interface {
    DecodeQuery(url.Values) (json.RawMessage, error)
    EncodeQuery(json.RawMessage, url.Values) error
}
```

`EncodeQuery` должен писать только transport-параметры (без `user_id`,
`exit_node_id`, `pw` - их добавляет `app.EncodeURL`). Секреты в URL должны быть
только те, без которых клиент не подключится.

Контракт ссылки `shampoore://`:

- top-level (добавляет `app.EncodeURL`): `type`, `pw` (персональный ключ
  пользователя), `user_id`, `exit_node_id` (нужен клиенту для `HELLO` и
  `AllowedExits`), `a.*` (advanced) и, при необходимости, `t64`.
- `t64` содержит только те поля transport JSON, которых нет в query; при
  разборе они мержатся поверх результата `DecodeQuery`. Старые ссылки с полным
  `t64` продолжают работать.
- Из transport-блока всегда вычищаются серверные/внутренние поля:
  `users`, `multiuser`, `encryption_password`, `exit_node_id`
  (`app.SanitizeClientTransport`). Ключ канала - только top-level `pw`;
  `exit_node_id` в transport не дублируется.
- Транспорт шифрует канал ровно один раз (`SecurePipe` с ключом пользователя).
  `bond`/`flowmux` - чистые агрегаторы и никогда не добавляют второй
  `SecurePipe` поверх subflow.

#### `Caps.Secrets` - автогенерация ключей

```go
type SecretProvider interface {
    SecretSpecs() []capability.SecretSpec
}
```

`SecretSpec`:

```go
type SecretSpec struct {
    Key       string
    Label     string
    Generator capability.SecretGenerator
    Aliases   []string
    Editable  bool
}
```

Панель генерирует значения при создании ноды и отдаёт их в
`RouteContext.Secrets`. Не храните секреты в коде - только описывайте генератор.

#### `Caps.Multi` - только мета-транспорт `multi`

`MultiComposer` - единственное исключение, где допустимо знать стратегии
`flowmux`/`bond`: это координация subflow, а не отдельный транспорт.
Обычный транспорт не должен реализовывать `Caps.Multi`.

```go
type MultiComposer interface {
    Strategies() []MultiStrategy
    Validate(MultiRequest) error
    BuildSubscription(MultiRequest) (Settings, error)
    BuildExit(MultiRequest) (Settings, error)
}
```

#### `Fields` - UI-форма без правки фронтенда

```go
type Field struct {
    Key         string
    Label       string
    Placeholder string
    Hint        string
    Type        FieldType // text | password | number | bool
    Required    bool
    Advanced    bool
    Internal    bool     // panel-managed, hidden from /api/templates
    ServerOnly  bool     // never sent to the client
    Role        FieldRole
    Default     string   // fills a freshly created transport
    Options     []string
}

type FieldRole string
const (
    RoleNone       FieldRole = ""
    RoleNamespace  FieldRole = "namespace"
    RoleIdentity   FieldRole = "identity"
    RoleMultiuser  FieldRole = "multiuser"
    RoleDecoyRepo  FieldRole = "decoy_repo"
    RoleServerOnly FieldRole = "server_only"
)
```

`Role` заменяет хардкод имён полей в ядре. Если поле несёт роль:

- `RoleNamespace` - `routeplan` принудительно пишет
  `RouteParams.Namespace()` (`route-<id>` / `route-<parent>-<child>`) и в
  клиентскую ссылку, и в серверный конфиг; namespace солит `SecurePipe`.
- `RoleIdentity` - `routeplan`/`app` подставляют реальный `user_id`
  пользователя и требуют `encryption_password`.
- `RoleMultiuser` - `app.TransportMultiuser`/`PatchUsers` читают именно это
  поле; поле автоматически вычищается из клиентского `t64`.
- `RoleDecoyRepo` - `panelstore` валидирует URL, `provisioner` скачивает сайт.
  Поле считается server-only автоматически.

Панель сама рисует поля узла/маршрута:

- `Advanced` уходит в `<details>`;
- `Options` рендерится как `<select>`;
- `password` - как скрытый ввод;
- `Internal` не попадает в `/api/templates`;
- `ServerOnly` не попадает в клиентскую ссылку/`t64`;
- `Required` показывается звёздочкой, финальную проверку делает
  `Descriptor.Validate`.

---

## 3. Вариант А: self-hosted транспорт с Relay

Схема:

```
Клиент -> Relay (ваш сервис) -> Exit (shampoore-server) -> Интернет
```

В этом варианте транспорт имеет `Caps.Relay`, поэтому панель требует Relay.

### 3.1. Уровни полей формы

Поля `app.Field` определяют, что видит оператор в форме маршрута:

- без флагов - основные поля, которые видны сразу (обычно домен/URL и автогенерируемые секреты);
- `Advanced: true` - убираются под спойлер "Расширенные параметры" (тюнинг, тайминги, пути);
- `Internal: true` - полностью скрыты: панель управляет ими сама (`user_id`, `multiuser`), в `/api/templates` они не попадают;
- `Default` - значение, которым заполняется только что созданный транспорт (например `room: "tunnel-1"`); уже сохранённые маршруты не переписываются.


### 3.2. Конфиг и дескриптор

```go
// internal/transport/my_relay_transport/register.go
package my_relay_transport

func init() {
    if err := app.RegisterDescriptor(app.Descriptor{
        Kind:        "my_relay_transport",
        DisplayName: "My Relay Transport",
        Description: "Self-hosted transport through a relay gateway",
        Fields: []app.Field{
            {Key: "room", Label: "Room", Type: app.FieldTypeText, Required: true},
            {Key: "secret", Label: "Room secret", Type: app.FieldTypePassword, Required: true},
            {Key: "utls_profile", Label: "uTLS Profile", Type: app.FieldTypeText,
                Advanced: true, Options: []string{"chrome", "firefox", "random"}},
        },
        Defaults: app.Values{
            "mux_flush_ms":        20,
            "mux_flush_threshold": 12000,
        },
        Caps: app.Capabilities{
            Relay:     relayProvider{},
            Multiuser: app.MultiuserConfig{},
            Secrets: app.SecretProviderFunc(func() []capability.SecretSpec {
                return []capability.SecretSpec{{
                    Key:       "my_secret",
                    Label:     "My transport secret",
                    Generator: capability.SecretGenerator{Kind: "hex", Bytes: 32},
                    Editable:  true,
                }}
            }),
        },
        DecodeURL: decodeURL,
        EncodeURL: encodeURL,
        Validate:  validate,

        RelayUpstream: "my-relay:9000",
        RelaySecrets:  []string{"my_secret"},
    }); err != nil {
        panic(err)
    }
}

// build.go - сборка регистрируется по роли, а не через Descriptor.Build.
func RegisterClientBuilders() {
    app.MustRegisterBuilder("my_relay_transport", app.RoleClient, build)
}

func RegisterServerBuilders() {
    app.MustRegisterBuilder("my_relay_transport", app.RoleServer, build)
}
```

### 3.3. Relay asset

```go
//go:embed relay_compose.yml.tmpl
var relayComposeTemplate string

type relayProvider struct{}

func (relayProvider) RelayUpstream() string  { return "my-relay:9000" }
func (relayProvider) RelaySecrets() []string { return []string{"my_secret"} }
func (relayProvider) SupportsDecoy() bool    { return true }

func (relayProvider) RelayAsset(ctx capability.RelayContext) (capability.RelayAsset, error) {
    // ctx.Domain - домен этой ноды; ctx.Secrets - секреты ноды;
    // ctx.ExitNodeIDs/ExitDomains - активные Exit-ноды маршрутов.
    compose, err := renderRelayCompose(relayComposeTemplate, ctx)
    if err != nil {
        return capability.RelayAsset{}, err
    }
    return capability.RelayAsset{
        Name:     "my-relay",
        Upstream: "my-relay:9000",
        Compose:  compose,
        Steps: []capability.NodeStep{
            {Name: "my relay init", Command: "docker exec my-relay init"},
        },
    }, nil
}
```

`RelayAsset`:

```go
type RelayAsset struct {
    Name      string
    Upstream  string
    DependsOn []string
    Compose   []byte
    Files     []Asset
    Steps     []NodeStep
    Domains   []string
}
```

- `Compose` вставляется в общий `docker-compose.yml` Relay-ноды;
- `Files` копируются в `/opt/shampoore`;
- `Steps` выполняются после `compose up`;
- `Upstream` используется Caddy (`reverse_proxy`).

### 3.4. Клиентский и серверный конфиг

```go
func buildClientConfig(p app.RouteParams) (app.Settings, error) {
    cfg := defaultConfig(p.Domain, p.Secret("my_secret"))
    if err := mergeRouteParams(&cfg, p.Transport); err != nil {
        return app.Settings{}, err
    }
    return settingsFor(&cfg, p, false)
}

func buildServerConfig(p app.RouteParams) (app.Settings, error) {
    cfg := defaultConfig(p.Domain, p.Secret("my_secret"))
    if err := mergeRouteParams(&cfg, p.Transport); err != nil {
        return app.Settings{}, err
    }
    cfg.Multiuser = true
    cfg.Users = []auth.UserSpec{}
    return settingsFor(&cfg, p, true)
}
```

`settingsFor` должен выставить:

- `Type: "my_relay_transport"`;
- `Transport` (JSON);
- `ExitNodeID: p.ExitNodeID`;
- `EncryptionPassword: p.EncryptionPassword`;
- `UserID` только для клиента.

### 3.5. `Build` и multiuser

```go
func build(ctx context.Context, s *app.Settings, role string,
    logger logging.ContextLogger, eff app.Values) (*app.BuildResult, error) {

    cfg, err := decodeConfig(s)
    if err != nil {
        return nil, err
    }
    tr, err := newTransport(cfg, role, s, logger, eff)
    if err != nil {
        return nil, err
    }

    if role == "server" {
        registry := auth.NewRegistry()
        if err := registry.Replace(cfg.Users); err != nil {
            return nil, err
        }
        srv := app.NewSingleSessionServer(tr, logger, tunnel.Config{
            FlushThreshold: eff.Int("mux_flush_threshold", 12000),
            FlushInterval:  time.Duration(eff.Int("mux_flush_ms", 20)) * time.Millisecond,
            Registry:       registry,
        }, registry, userIDs(cfg.Users))
        return &app.BuildResult{SessionServer: srv, UserRegistry: registry}, nil
    }

    return &app.BuildResult{Transport: tr}, nil
}
```

Для транспорта с отдельными комнатами на пользователя можно реализовать
собственный `SessionServer` (как `sws`) и поддержать `AggregableSession`.

---

## 4. Вариант Б: внешний / SaaS-транспорт без Relay

Схема:

```
Клиент -> Внешний сервис <- Exit
```

В этом варианте:

- `Caps.Relay == nil`;
- панель ставит `supports_relay=false` и скрывает выбор Relay;
- `relay_node_id` запрещён;
- параметры и секреты внешнего сервиса приходят из `transport_json` маршрута;
- на Exit используется `SingleSessionServer`.

### 4.1. Дескриптор

```go
func init() {
    _ = app.RegisterDescriptor(app.Descriptor{
        Kind:        "my_saas_transport",
        DisplayName: "My SaaS Transport",
        Description: "External service transport",
        Fields: []app.Field{
            {Key: "endpoint", Label: "Service endpoint", Type: app.FieldTypeText, Required: true},
            {Key: "token", Label: "Service token", Type: app.FieldTypePassword, Required: true},
        },
        Caps: app.Capabilities{
            Multiuser: app.MultiuserConfig{},
        },
        DecodeURL: decodeURL,
        EncodeURL: encodeURL,
        Validate:  validate,
    })
}

// build.go - та же сигнатура Builder для обеих ролей.
func RegisterClientBuilders() {
    app.MustRegisterBuilder("my_saas_transport", app.RoleClient, build)
}

func RegisterServerBuilders() {
    app.MustRegisterBuilder("my_saas_transport", app.RoleServer, build)
}
```

`Caps.Relay` отсутствует - это главный сигнал панели, что транспорт внешний.

### 4.2. Общие параметры из `transport_json`

```go
type Config struct {
    Endpoint  string          `json:"endpoint"`
    Token     string          `json:"token"`
    UserID    string          `json:"user_id,omitempty"`
    Users     []auth.UserSpec `json:"users,omitempty"`
    Multiuser bool            `json:"multiuser,omitempty"`
}

func routeConfig(p app.RouteParams, server bool) (app.Settings, error) {
    cfg := Config{}
    if len(p.Transport) > 0 {
        if err := json.Unmarshal(p.Transport, &cfg); err != nil {
            return app.Settings{}, err
        }
    }
    if err := cfg.Validate(); err != nil {
        return app.Settings{}, err
    }
    if server {
        cfg.Multiuser = true
        cfg.Users = []auth.UserSpec{}
    }
    raw, _ := app.MarshalTransportOptions(cfg, server)
    out := app.Settings{
        Name:               p.RouteName,
        Type:               "my_saas_transport",
        Transport:          raw,
        ExitNodeID:         p.ExitNodeID,
        EncryptionPassword: p.EncryptionPassword,
    }
    if !server {
        out.UserID = p.UserID
    }
    return out, nil
}

func buildClientConfig(p app.RouteParams) (app.Settings, error) { return routeConfig(p, false) }
func buildServerConfig(p app.RouteParams) (app.Settings, error) { return routeConfig(p, true) }
```

**Важно:** клиент и Exit подключаются к внешнему сервису с одинаковыми
параметрами. `routeplan` передаёт один и тот же `transport_json` в оба
`Caps.Client` и `Caps.Server`.

### 4.3. Сервер

```go
func build(ctx context.Context, s *app.Settings, role string,
    logger logging.ContextLogger, eff app.Values) (*app.BuildResult, error) {

    cfg, err := decodeConfig(s)
    if err != nil {
        return nil, err
    }
    tr, err := newTransport(cfg, role, s, logger, eff)
    if err != nil {
        return nil, err
    }

    if role == "server" {
        registry := auth.NewRegistry()
        if err := registry.Replace(cfg.Users); err != nil {
            return nil, err
        }
        srv := app.NewSingleSessionServer(tr, logger, tunnel.Config{
            FlushThreshold: eff.Int("mux_flush_threshold", 12000),
            FlushInterval:  time.Duration(eff.Int("mux_flush_ms", 20)) * time.Millisecond,
            Registry:       registry,
        }, registry, userIDs(cfg.Users))
        return &app.BuildResult{SessionServer: srv, UserRegistry: registry}, nil
    }
    return &app.BuildResult{Transport: tr}, nil
}
```

Для `multi` этого достаточно: `SingleSessionServer` реализует и
`app.SessionServer`, и `app.AggregableSession`.

---

## 5. Чек-лист перед коммитом

```bash
cd /path/to/shampoore-core

gofmt -w internal cmd mobile panel
go build ./...
go vet ./...
go test -count=1 ./internal/transport/... ./internal/architecture ./internal/app \
  ./internal/panelstore ./internal/panelstore/apppolicy \
  ./internal/routeplan ./internal/provisioner ./panel
# bond/flowmux тесты долгие - всегда с увеличенным таймаутом:
go test -timeout 180s -count=1 ./internal/multipipe/...
# если менялся клиент/мобильный слой:
PATH="$HOME/go/bin:$PATH" ./build_aar.sh
node --check panel/static/app.js
node --check panel/static/route-standalone.js
python3 -m json.tool panel/static/locales/ru.json > /dev/null
```

Проверьте вручную:

1. **Одиночный маршрут**
   - self-hosted: создайте Relay-ноду с вашим транспортом и Exit-ноду;
   - SaaS: создайте только Exit-ноду, заполните поля транспорта в маршруте;
   - скопируйте `shampoore://` и запустите `shampoore-client`.
2. **Подписка**
   - создайте пользователя, добавьте маршрут в `allowed_route_ids`;
   - проверьте `/sub/<token>` и оффлайн-bundle.
3. **`multi`**
   - соберите `flowmux` и `bond` с вашим транспортом + любым другим;
   - проверьте, что `SessionServer`/`SingleSessionServer` отдаёт транспорт
     в `SessionTransportSink` и трафик идёт.
4. **Панель**
   - транспорт появился в форме узла (если есть `Caps.Relay`) или маршрута
     (если есть `Caps.Client`);
   - `supports_relay` соответствует наличию `Caps.Relay`;
   - поля `Advanced`/`Options`/`Internal` отрисовались верно;
   - изменения маршрута помечают Exit/Relay баннером "Требуется деплой" -
     деплой запускается кнопкой, а не автоматически.
5. **Relay (если есть `Caps.Relay`)**
   - `RelayUpstream()` содержит порт, `RelaySecrets()` реально есть в секретах
     ноды, `RelayPortSpan`/`RelaySignalPortIndex` не пересекаются между
     инстансами;
   - если нужен sidecar - объявлен через `RelaySidecars()` и `-h`
     `shampoore-relay` показывает его флаги.
6. **Decoy-сайт (если `SupportsDecoy()`)**
   - `decoys/<kind>/` содержит `index.html` и ассеты, но не `README.md`
     и не внутренний профиль (`ws-shape.json`);
   - `DefaultDecoy()` возвращает `decoys.Site("<kind>")`, каталог добавлен в
     `//go:embed` в `decoys/embed.go`;
   - страница читает поток и не скачивает служебный профиль.
7. **Архитектура**
   - в `panel/`, `panelstore/`, `routeplan/`, `provisioner/`, `cmd/`, `mobile/`
     и фронтенде нет literals вашего `Kind`;
   - `internal/architecture` проходит: concrete-импортов нет, composition root
     содержит `register.go` вашего пакета, в non-transport коде нет
     vendor-специфичных слов (`minio`/`jellyfin`/`livekit`);
   - профиль трафика и сайт лежат в транспорте, а не в движке.

Если всё зелёное - транспорт готов: панель, провижинер и `multi` уже умеют с
ним работать без единой правки в их коде.
