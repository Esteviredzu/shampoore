package livekit_datachannel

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

//go:embed livekit.yaml.tmpl
var livekitTemplate string

type relayProvider struct{}

func (relayProvider) RelayUpstream() string { return "livekit:7880" }

func (relayProvider) RelaySecrets() []string {
	return []string{"livekit_api_key", "livekit_api_secret"}
}

func (relayProvider) RelayPortSpan() int        { return 3 }
func (relayProvider) RelaySignalPortIndex() int { return 0 }

func (relayProvider) SupportsDecoy() bool { return false }

func (relayProvider) RelayAsset(ctx capability.RelayContext) (capability.RelayAsset, error) {
	apiKey := strings.TrimSpace(ctx.Secrets["livekit_api_key"])
	apiSecret := strings.TrimSpace(ctx.Secrets["livekit_api_secret"])
	if apiKey == "" || apiSecret == "" {
		return capability.RelayAsset{}, fmt.Errorf("livekit: livekit_api_key and livekit_api_secret are required")
	}
	name := strings.TrimSpace(ctx.ServiceName)
	if name == "" {
		name = "livekit"
	}
	ports := make([]int, 0, 3)
	for _, port := range ctx.Ports {
		if port > 0 {
			ports = append(ports, port)
		}
	}
	if len(ports) < 3 {
		ports = []int{7880, 7881, 7882}
	}
	configFile := "livekit-" + name + ".yaml"
	compose, err := renderTemplate("livekit-relay", relayComposeTemplate, struct {
		Name       string
		ConfigFile string
		LocalRelay bool
		Ports      []int
	}{
		Name:       name,
		ConfigFile: configFile,
		LocalRelay: ctx.LocalRelay,
		Ports:      ports,
	})
	if err != nil {
		return capability.RelayAsset{}, err
	}
	config, err := renderTemplate("livekit-config", livekitTemplate, struct {
		APIKey    string
		APISecret string
		Ports     []int
	}{APIKey: apiKey, APISecret: apiSecret, Ports: ports})
	if err != nil {
		return capability.RelayAsset{}, err
	}
	return capability.RelayAsset{
		Name:          name,
		Upstream:      name + ":7880",
		LocalUpstream: fmt.Sprintf("127.0.0.1:%d", ports[0]),
		Compose:       compose,
		Files: []capability.Asset{{
			Name: configFile,
			Mode: 0o600,
			Data: config,
		}},
	}, nil
}

func renderTemplate(name, source string, data any) ([]byte, error) {
	tmpl, err := template.New(name).Parse(source)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
