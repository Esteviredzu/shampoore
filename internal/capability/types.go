package capability

import (
	"context"
	"io/fs"

	"github.com/Esteviredzu/shampoore/internal/logging"
)

type SecretGenerator struct {
	Kind   string `json:"kind"`
	Bytes  int    `json:"bytes,omitempty"`
	Prefix string `json:"prefix,omitempty"`
}

type SecretSpec struct {
	Key       string          `json:"key"`
	Label     string          `json:"label"`
	Generator SecretGenerator `json:"generator"`
	Aliases   []string        `json:"aliases,omitempty"`
	Editable  bool            `json:"editable"`
}

type Asset struct {
	Name string
	Mode int64
	Data []byte
}

type NodeStep struct {
	Name    string
	Command string
}

type RelayContext struct {
	NodeID     int64
	NodeName   string
	Domain     string
	LocalRelay bool
	Secrets    map[string]string

	ServiceName string

	Ports []int

	RouteID      int64
	SubflowIndex int

	RouteIDs    []int64
	ExitNodeIDs []int64
	ExitDomains []string
}

type RelayHTTPGuard struct {
	AuthHeader string

	AuthPattern string

	BlockPaths []string

	ETag string

	DecoyDir string

	PassPaths []string

	SanitizeIPs bool
}

type RelayAsset struct {
	Name          string
	Upstream      string
	LocalUpstream string
	DependsOn     []string
	Compose       []byte
	Files         []Asset
	Steps         []NodeStep
	Domains       []string

	StripProxyHeaders bool

	HTTP *RelayHTTPGuard
}

type DecoyProvider interface {
	DefaultDecoy() fs.FS
}

type SidecarEnv struct {
	Get func(key string) string

	Logger logging.ContextLogger
}

type SidecarStop func(context.Context) error

type RelaySidecar struct {
	Name string

	Options []string

	Enabled func(SidecarEnv) bool

	Start func(ctx context.Context, env SidecarEnv) (SidecarStop, error)
}
