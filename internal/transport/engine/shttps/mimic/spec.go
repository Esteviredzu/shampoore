package mimic

import (
	"net/http"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/httpstream"
)

type FallbackFunc func(upstream string, logger logging.ContextLogger) http.Handler

type RelayTemplateData struct {
	Name string

	Domain string

	Secret string

	LocalRelay bool

	Ports []int

	Prefix string

	BrokerListen string

	SidecarUpstream string

	SignalPort int

	MediaPort int
}

type Spec struct {
	Kind string

	DisplayName string
	Description string

	Engine string

	SecretKey string

	SecretField string

	SecretAlias string

	SecretLabel string

	DomainField string

	DefaultScheme string

	Profile httpstream.MimicProfile

	Fallback FallbackFunc

	DefaultUpstreamURL string

	DefaultBrokerListen string

	SidecarUpstream string

	RelayUpstream string

	RelayUpstreamPattern string

	RelayPortSpan        int
	RelaySignalPortIndex int

	SignalPort int
	MediaPort  int

	RelayCompose string

	SupportsDecoy bool

	ExtraFields []app.Field

	Defaults app.Values

	Aliases []string
}

func (s Spec) SidecarPrefix() string {
	if p := strings.TrimSpace(s.Kind); p != "" {
		return p
	}
	return "mimic"
}

func (s Spec) ProfileFor(utls string) httpstream.MimicProfile {
	profile := s.Profile
	profile.UTLSProfile = strings.TrimSpace(utls)
	return profile.Normalize()
}

func (s Spec) sidecarUpstream(name string) string {
	tmpl := strings.TrimSpace(s.SidecarUpstream)
	if tmpl == "" {
		return ""
	}
	return strings.Replace(tmpl, "%s", name, 1)
}
