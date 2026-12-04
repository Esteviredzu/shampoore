package jellyfin

import (
	"bytes"
	_ "embed"
	"fmt"
	"strings"
	"text/template"

	"github.com/Esteviredzu/shampoore/internal/capability"
)

//go:embed relay_compose.yml.tmpl
var relayComposeTemplate string

type relayProvider struct{}

func (relayProvider) RelayUpstream() string { return "jellyfin-broker:8097" }

func (relayProvider) RelaySecrets() []string { return []string{"jellyfin_secret"} }

func (relayProvider) RelayPortSpan() int        { return 2 }
func (relayProvider) RelaySignalPortIndex() int { return 1 }

func (relayProvider) SupportsDecoy() bool { return false }

func (relayProvider) RelaySidecars() []capability.RelaySidecar {
	return []capability.RelaySidecar{brokerSidecar()}
}

func (relayProvider) RelayAsset(ctx capability.RelayContext) (capability.RelayAsset, error) {
	secret := strings.TrimSpace(ctx.Secrets["jellyfin_secret"])
	if secret == "" {
		return capability.RelayAsset{}, fmt.Errorf("jellyfin: missing jellyfin_secret")
	}
	name := strings.TrimSpace(ctx.ServiceName)
	if name == "" {
		name = "jellyfin"
	}
	ports := make([]int, 0, 2)
	for _, port := range ctx.Ports {
		if port > 0 {
			ports = append(ports, port)
		}
	}
	if len(ports) < 2 {
		ports = []int{8096, 8097}
	}
	tmpl, err := template.New("jellyfin-relay").Parse(relayComposeTemplate)
	if err != nil {
		return capability.RelayAsset{}, err
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, struct {
		Name       string
		Domain     string
		Secret     string
		LocalRelay bool
		Ports      []int
	}{
		Name:       name,
		Domain:     ctx.Domain,
		Secret:     secret,
		LocalRelay: ctx.LocalRelay,
		Ports:      ports,
	}); err != nil {
		return capability.RelayAsset{}, err
	}
	return capability.RelayAsset{
		Name:          name + "-broker",
		Upstream:      name + "-broker:8097",
		LocalUpstream: fmt.Sprintf("127.0.0.1:%d", ports[1]),
		Compose:       buf.Bytes(),
	}, nil
}
