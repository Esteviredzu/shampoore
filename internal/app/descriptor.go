package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/Esteviredzu/shampoore/internal/logging"
)

type FieldType string

const (
	FieldTypeText     FieldType = "text"
	FieldTypePassword FieldType = "password"
	FieldTypeNumber   FieldType = "number"
	FieldTypeBool     FieldType = "bool"
)

type FieldRole string

const (
	RoleNone FieldRole = ""

	RoleNamespace FieldRole = "namespace"

	RoleIdentity FieldRole = "identity"

	RoleMultiuser FieldRole = "multiuser"

	RoleDecoyRepo FieldRole = "decoy_repo"

	RoleServerOnly FieldRole = "server_only"
)

type Field struct {
	Key         string    `json:"key"`
	Label       string    `json:"label"`
	Placeholder string    `json:"placeholder,omitempty"`
	Hint        string    `json:"hint,omitempty"`
	Type        FieldType `json:"type"`
	Required    bool      `json:"required,omitempty"`

	Advanced bool `json:"advanced,omitempty"`

	Internal bool `json:"internal,omitempty"`

	ServerOnly bool `json:"server_only,omitempty"`

	Role FieldRole `json:"role,omitempty"`

	Default string `json:"default,omitempty"`

	Options []string `json:"options,omitempty"`
}

type Builder func(
	ctx context.Context,
	s *Settings,
	role string,
	logger logging.ContextLogger,
	cfg Values,
) (*BuildResult, error)

type RouteParams struct {
	RouteID   int64
	RouteName string

	SubRouteID   int64
	SubRouteName string

	Role RouteRole

	UserID     string
	ExitNodeID string

	Domain string

	EncryptionPassword string
	Secrets            map[string]string
	Advanced           Values

	Transport json.RawMessage
}

type RouteContext = RouteParams

func (p RouteParams) Secret(key string) string {
	if p.Secrets == nil {
		return ""
	}
	return p.Secrets[key]
}

func (p RouteParams) Namespace() string {
	if p.SubRouteID > 0 && p.SubRouteID != p.RouteID {
		return "route-" + strconv.FormatInt(p.RouteID, 10) + "-" + strconv.FormatInt(p.SubRouteID, 10)
	}
	if p.RouteID > 0 {
		return "route-" + strconv.FormatInt(p.RouteID, 10)
	}
	if name := strings.TrimSpace(p.RouteName); name != "" {
		return name
	}
	return "route"
}

func MarshalTransportOptions(cfg any, forceEmptyUsers bool) (json.RawMessage, error) {
	raw, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	if !forceEmptyUsers {
		return raw, nil
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	obj["users"] = []any{}
	return json.Marshal(obj)
}

type RouteConfigBuilder func(RouteParams) (Settings, error)

type Descriptor struct {
	Kind        string
	DisplayName string
	Description string

	Engine string

	Fields []Field

	DomainField string

	DefaultScheme string

	Caps Capabilities

	DecodeURL func(q url.Values) (json.RawMessage, error)

	EncodeURL func(raw json.RawMessage, q url.Values) error

	Validate func(raw json.RawMessage) error

	FinalizeRoute func(ctx RouteContext, raw json.RawMessage) (json.RawMessage, error)

	NormalizeRouteTransport func(raw json.RawMessage) (json.RawMessage, error)

	ClientTransport func(raw json.RawMessage) (json.RawMessage, error)

	ChannelKey func(raw json.RawMessage) string

	Defaults Values

	Build Builder

	Aliases []string

	DefaultRelay bool

	BuildSubscriptionConfig RouteConfigBuilder

	BuildServerConfig RouteConfigBuilder

	RelayUpstream string

	RelaySecrets []string
}

var (
	descriptorsMu sync.RWMutex
	descriptors   = map[string]Descriptor{}
	descriptorIDs = map[string]string{}
)

func RegisterDescriptor(d Descriptor) error {
	if d.Kind == "" {
		return errors.New("app: descriptor kind is empty")
	}

	if d.Defaults == nil {
		d.Defaults = NewValues()
	}
	d = d.adaptLegacyCapabilities()
	d = d.bindMultiuser()

	descriptorsMu.Lock()
	defer descriptorsMu.Unlock()

	if _, exists := descriptors[d.Kind]; exists {
		return fmt.Errorf("app: descriptor %q already registered", d.Kind)
	}
	if owner, exists := descriptorIDs[d.Kind]; exists && owner != d.Kind {
		return fmt.Errorf("app: descriptor id %q is already an alias of %q", d.Kind, owner)
	}
	aliases := make([]string, 0, len(d.Aliases))
	for _, raw := range d.Aliases {
		alias := strings.TrimSpace(raw)
		if alias == "" || alias == d.Kind {
			continue
		}
		if _, exists := descriptors[alias]; exists {
			return fmt.Errorf("app: descriptor alias %q conflicts with a kind", alias)
		}
		if owner, exists := descriptorIDs[alias]; exists && owner != d.Kind {
			return fmt.Errorf("app: descriptor alias %q already registered by %q", alias, owner)
		}
		aliases = append(aliases, alias)
	}
	for _, alias := range aliases {
		descriptorIDs[alias] = d.Kind
	}
	descriptors[d.Kind] = d
	return nil
}

func DescriptorFor(kind string) (Descriptor, bool) {
	descriptorsMu.RLock()
	defer descriptorsMu.RUnlock()
	if d, ok := descriptors[kind]; ok {
		return d, true
	}
	if id, ok := descriptorIDs[kind]; ok {
		if d, ok := descriptors[id]; ok {
			return d, true
		}
	}
	return Descriptor{}, false
}

func AllDescriptors() []Descriptor {
	descriptorsMu.RLock()
	defer descriptorsMu.RUnlock()

	out := make([]Descriptor, 0, len(descriptors))
	for _, d := range descriptors {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Kind < out[j].Kind
	})
	return out
}

func (d Descriptor) HasField(key string) bool {
	for _, f := range d.Fields {
		if f.Key == key {
			return true
		}
	}
	return false
}

func (d Descriptor) FieldByRole(role FieldRole) (Field, bool) {
	if role == RoleNone {
		return Field{}, false
	}
	for _, f := range d.Fields {
		if f.Role == role {
			return f, true
		}
	}
	return Field{}, false
}

func (d Descriptor) HasRole(role FieldRole) bool {
	_, ok := d.FieldByRole(role)
	return ok
}

func ClientVisible(f Field) bool {
	if f.Internal || f.ServerOnly {
		return false
	}
	switch f.Role {
	case RoleServerOnly, RoleDecoyRepo:
		return false
	}
	return true
}

func (d Descriptor) ClientFields() []Field {
	out := make([]Field, 0, len(d.Fields))
	for _, f := range d.Fields {
		if ClientVisible(f) {
			out = append(out, f)
		}
	}
	return out
}

func (d Descriptor) PanelFields() []Field {
	out := make([]Field, 0, len(d.Fields))
	for _, f := range d.Fields {
		if f.Internal {
			continue
		}
		out = append(out, f)
	}
	return out
}

func (d Descriptor) ProtocolKeys() map[FieldRole]string {
	out := make(map[FieldRole]string, 4)
	for _, f := range d.Fields {
		if f.Role == RoleNone || f.Key == "" {
			continue
		}
		if _, exists := out[f.Role]; exists {
			continue
		}
		out[f.Role] = f.Key
	}
	return out
}

func TransportChannelKey(kind string, raw json.RawMessage) string {
	d, ok := DescriptorFor(kind)
	if !ok || d.ChannelKey == nil || len(raw) == 0 {
		return ""
	}
	return strings.TrimSpace(d.ChannelKey(raw))
}
