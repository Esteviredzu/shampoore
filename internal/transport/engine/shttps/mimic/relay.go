package mimic

import (
	"bytes"
	"fmt"
	"strings"
	"text/template"

	"github.com/Esteviredzu/shampoore/internal/capability"
)

type RelayProvider struct {
	spec Spec
}

func NewRelayProvider(spec Spec) RelayProvider { return RelayProvider{spec: spec} }

func (p RelayProvider) RelayUpstream() string { return p.spec.RelayUpstream }

func (p RelayProvider) RelaySecrets() []string {
	if strings.TrimSpace(p.spec.SecretKey) == "" {
		return []string{}
	}
	return []string{p.spec.SecretKey}
}

func (p RelayProvider) RelayPortSpan() int {
	if p.spec.RelayPortSpan <= 0 {
		return 2
	}
	return p.spec.RelayPortSpan
}

func (p RelayProvider) RelaySignalPortIndex() int {
	if p.spec.RelaySignalPortIndex <= 0 {
		return 1
	}
	return p.spec.RelaySignalPortIndex
}

func (p RelayProvider) SupportsDecoy() bool { return p.spec.SupportsDecoy }

func (p RelayProvider) RelayAsset(ctx capability.RelayContext) (capability.RelayAsset, error) {
	secret := strings.TrimSpace(ctx.Secrets[p.spec.SecretKey])
	if secret == "" {
		return capability.RelayAsset{}, fmt.Errorf("%s: missing %s", p.spec.Kind, p.spec.SecretKey)
	}
	name := strings.TrimSpace(ctx.ServiceName)
	if name == "" {
		name = p.spec.SidecarPrefix()
	}
	span := p.RelayPortSpan()
	ports := make([]int, 0, span)
	for _, port := range ctx.Ports {
		if port > 0 {
			ports = append(ports, port)
		}
	}
	if len(ports) < span {
		ports = nil
	}

	signalPort, mediaPort := p.spec.SignalPort, p.spec.MediaPort
	if idx := p.RelaySignalPortIndex(); idx < len(ports) {
		signalPort = ports[idx]
	}
	if signalPort <= 0 {
		signalPort = 8097
	}
	if mediaPort <= 0 {
		mediaPort = 8096
	}

	data := RelayTemplateData{
		Name:            name,
		Domain:          ctx.Domain,
		Secret:          secret,
		LocalRelay:      ctx.LocalRelay,
		Ports:           ports,
		Prefix:          p.spec.SidecarPrefix(),
		BrokerListen:    p.spec.DefaultBrokerListen,
		SidecarUpstream: p.spec.sidecarUpstream(name),
		SignalPort:      signalPort,
		MediaPort:       mediaPort,
	}
	compose, err := renderCompose(p.spec.Kind, p.spec.RelayCompose, data)
	if err != nil {
		return capability.RelayAsset{}, err
	}

	asset := capability.RelayAsset{
		Name:    name + "-broker",
		Compose: compose,
	}

	if idx := p.RelaySignalPortIndex(); idx < len(ports) {
		asset.Upstream = fmt.Sprintf("127.0.0.1:%d", ports[idx])
		asset.LocalUpstream = asset.Upstream
	}
	if asset.Upstream == "" {
		asset.Upstream = p.spec.RelayUpstreamFor(name)
	}
	return asset, nil
}

func (s Spec) RelayUpstreamFor(name string) string {
	pattern := strings.TrimSpace(s.RelayUpstreamPattern)
	if pattern == "" {
		return strings.TrimSpace(s.RelayUpstream)
	}
	return strings.Replace(pattern, "%s", name, 1)
}

func renderCompose(kind, tmpl string, data RelayTemplateData) ([]byte, error) {
	if strings.TrimSpace(tmpl) == "" {
		return nil, fmt.Errorf("%s: relay compose template is empty", kind)
	}
	parsed, err := template.New(kind + "-relay").Parse(tmpl)
	if err != nil {
		return nil, fmt.Errorf("%s: relay compose: %w", kind, err)
	}
	var buf bytes.Buffer
	if err := parsed.Execute(&buf, data); err != nil {
		return nil, fmt.Errorf("%s: relay compose: %w", kind, err)
	}
	return buf.Bytes(), nil
}
