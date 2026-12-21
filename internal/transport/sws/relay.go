package sws

import (
	"bytes"
	_ "embed"
	"fmt"
	"io/fs"
	"strings"
	"text/template"

	"github.com/Esteviredzu/shampoore/decoys"
	"github.com/Esteviredzu/shampoore/internal/capability"
)

//go:embed relay_compose.yml.tmpl
var relayComposeTemplate string

type relayProvider struct{}

func (relayProvider) RelayUpstream() string { return "relay:8787" }

func (relayProvider) RelaySecrets() []string { return []string{"sws_password"} }

func (relayProvider) RelayPortSpan() int        { return 1 }
func (relayProvider) RelaySignalPortIndex() int { return 0 }

func (relayProvider) SupportsDecoy() bool { return true }

func (relayProvider) DefaultDecoy() fs.FS { return decoys.Site("sws") }

func (relayProvider) RelayAsset(ctx capability.RelayContext) (capability.RelayAsset, error) {
	password := strings.TrimSpace(ctx.Secrets["sws_password"])
	if password == "" {
		return capability.RelayAsset{}, fmt.Errorf("sws: missing sws_password")
	}
	name := strings.TrimSpace(ctx.ServiceName)
	if name == "" {
		name = "relay"
	}
	port := 0
	if len(ctx.Ports) > 0 {
		port = ctx.Ports[0]
	}
	if port <= 0 {
		port = 8787
	}
	tmpl, err := template.New("sws-relay").Parse(relayComposeTemplate)
	if err != nil {
		return capability.RelayAsset{}, err
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, struct {
		Name       string
		Password   string
		LocalRelay bool
		Port       int
	}{
		Name:       name,
		Password:   password,
		LocalRelay: ctx.LocalRelay,
		Port:       port,
	}); err != nil {
		return capability.RelayAsset{}, err
	}
	return capability.RelayAsset{
		Name: name,

		Upstream:          fmt.Sprintf("127.0.0.1:%d", port),
		LocalUpstream:     fmt.Sprintf("127.0.0.1:%d", port),
		Compose:           buf.Bytes(),
		StripProxyHeaders: true,
	}, nil
}
