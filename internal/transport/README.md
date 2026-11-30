# Как написать и подключить свой транспорт в shampoore

Этот гайд рассчитан на стороннего разработчика: после прочтения одного файла
должно быть понятно, как добавить транспорт, чтобы он автоматически появился в
панели, провижинере, `multi` (`flowmux` / `bond`) и в ссылках `shampoore://`.

Главный принцип: **панель, `panelstore`, `routeplan`, провижинер и CLI не знают
имён транспортов**. Они работают только через `app.Descriptor`, `app.Capabilities`
и поля `Descriptor.Fields`.

---

## 1. Plug-and-Play: ровно два шага

### Шаг 1. Создайте пакет

```
internal/transport/my_transport/
├── register.go        # init() + app.RegisterDescriptor
├── transport.go       # реализация transport.Transport / transport.Pipe
├── config.go          # JSON-конфиг и валидация
├── url.go             # LinkCodec для shampoore://
├── relay.go           # только если Caps.Relay != nil
└── relay_compose.yml.tmpl
```

Пакет импортирует `internal/app`, `internal/capability`, `internal/transport`,
`internal/logging`, `internal/auth` и, при необходимости,
`internal/core/security`, `internal/multiplexing/tunnel`.

### Шаг 2. Добавьте blank-import в composition root

`internal/transport/all/all.go`:

```go
import (
    _ "github.com/Esteviredzu/shampoore/internal/transport/my_transport"
)
```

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

`app.BuildRuntime` сам оборачивает `Pipe` в транспортный адаптер.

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

    Caps Capabilities

    DecodeURL func(url.Values) (json.RawMessage, error)
    EncodeURL func(json.RawMessage, url.Values) error
    Validate  func(json.RawMessage) error

    Defaults Values
    Build    Builder

    Aliases      []string
    DefaultRelay bool

    BuildSubscriptionConfig RouteConfigBuilder
    BuildServerConfig       RouteConfigBuilder
    RelayUpstream           string
    RelaySecrets            []string
}
```

`Kind` - единственный идентификатор транспорта. Он попадает в:

- `Settings.Type`;
- `shampoore://?type=...`;
- `panelstore.Route.TransportType`;
- `transports[].type` в `multi`.

`Build` вызывается на клиенте и на Exit с ролью `"client"` или `"server"`.
Не хардкодьте роль по имени транспорта - используйте аргумент `role`.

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
    SupportsDecoy() bool
}
```

- `RelayAsset` возвращает docker-compose-фрагмент, файлы и post-deploy шаги.
- `RelayContext` содержит `NodeID`, `NodeName`, `Domain`, `LocalRelay`,
  `Secrets`, `RouteIDs`, `ExitNodeIDs`, `ExitDomains`.
- `RelaySecrets()` - ключи, которые обязаны быть в секретах Relay-ноды.
- `SupportsDecoy()` - можно ли включить сайт-приманку (`Caddy`).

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
есть `"multiuser": true`. Node-agent вызывает `PatchUsers` каждые 2 секунды,
поэтому лимиты, срок, трафик и `active_user_ids` применяются без redeploy.

Серверный `Build` должен:

1. разобрать `users`;
2. собрать `auth.UserRegistry`;
3. вернуть `BuildResult.UserRegistry`;
4. для `Caps.Multiuser` использовать этот registry в tunnel/session server.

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
    Options     []string
}
```

Панель сама рисует поля узла/маршрута:

- `Advanced` уходит в `<details>`;
- `Options` рендерится как `<select>`;
- `password` - как скрытый ввод;
- `Required` показывается звёздочкой, финальную проверку делает
  `Descriptor.Validate`.

---

## 3. Вариант А: self-hosted транспорт с Relay

Схема:

```
Клиент → Relay (ваш сервис) → Exit (shampoore-server) → Интернет
```

В этом варианте транспорт имеет `Caps.Relay`, поэтому панель требует Relay.

### 3.1. Уровни полей формы

Поля `app.Field` определяют, что видит оператор в форме маршрута:

- без флагов — основные поля, которые видны сразу (обычно домен/URL и автогенерируемые секреты);
- `Advanced: true` — убираются под спойлер «Расширенные параметры» (тюнинг, тайминги, пути);
- `Internal: true` — полностью скрыты: панель управляет ими сама (`user_id`, `multiuser`), в `/api/templates` они не попадают;
- `Default` — значение, которым заполняется только что созданный транспорт (например `room: "tunnel-1"`); уже сохранённые маршруты не переписываются.


### 3.1. Конфиг и дескриптор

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
        Build:     build,

        BuildSubscriptionConfig: buildClientConfig,
        BuildServerConfig:       buildServerConfig,
        RelayUpstream:           "my-relay:9000",
        RelaySecrets:            []string{"my_secret"},
    }); err != nil {
        panic(err)
    }
}
```

### 3.2. Relay asset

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

### 3.3. Клиентский и серверный конфиг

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

### 3.4. `Build` и multiuser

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
собственный `SessionServer` (как `raw_ws`) и поддержать `AggregableSession`.

---

## 4. Вариант Б: внешний / SaaS-транспорт без Relay

Схема:

```
Клиент → Внешний сервис ← Exit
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
        Build:     build,

        BuildSubscriptionConfig: buildClientConfig,
        BuildServerConfig:       buildServerConfig,
    })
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
cd /home/archer/mans/projects/shampoore-core

gofmt -w internal/transport/<my_transport>
go build ./...
go test ./internal/transport/... ./internal/architecture ./internal/app \
  ./internal/panelstore ./internal/panelstore/apppolicy \
  ./internal/routeplan ./internal/provisioner ./panel
go test -race ./internal/transport/<my_transport> ./internal/architecture
node --check panel/static/app.js
node --check panel/static/route-standalone.js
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
   - поля `Advanced`/`Options` отрисовались;
   - после изменения маршрута Exit/Relay переразвернулись.
5. **Архитектура**
   - в `panel/`, `panelstore/`, `routeplan/`, `provisioner/`, `cmd/`, `mobile/`
     и фронтенде нет literals вашего `Kind`;
   - `internal/architecture` проходит: concrete-импортов нет, composition root
     содержит ваш пакет.

Если всё зелёное - транспорт готов: панель, провижинер и `multi` уже умеют с
ним работать без единой правки в их коде.
