package provisioner

import (
	"context"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

const pluginRelayKind = "provisioner_plugin_relay"

type pluginRelayCaps struct{}

func (pluginRelayCaps) RelayUpstream() string     { return "plugin:1234" }
func (pluginRelayCaps) RelaySecrets() []string    { return []string{"plugin_secret"} }
func (pluginRelayCaps) RelayPortSpan() int        { return 1 }
func (pluginRelayCaps) RelaySignalPortIndex() int { return 0 }
func (pluginRelayCaps) SupportsDecoy() bool       { return true }

func (pluginRelayCaps) RelayAsset(ctx capability.RelayContext) (capability.RelayAsset, error) {
	name := ctx.ServiceName
	if name == "" {
		name = "plugin"
	}
	return capability.RelayAsset{
		Name:          name,
		Upstream:      name + ":1234",
		LocalUpstream: "127.0.0.1:1234",
		Compose:       []byte("  " + name + ":\n    image: busybox\n    command: [\"true\"]\n"),
		Files: []capability.Asset{{
			Name: "plugin.conf",
			Mode: 0o600,
			Data: []byte("domain=" + ctx.Domain + "\n"),
		}},
		Steps: []capability.NodeStep{{Name: "plugin step", Command: "true"}},
	}, nil
}

func registerPluginRelay() {
	if _, ok := app.DescriptorFor(pluginRelayKind); ok {
		return
	}
	_ = app.RegisterDescriptor(app.Descriptor{
		Kind:        pluginRelayKind,
		DomainField: "url",
		Build: func(context.Context, *app.Settings, string, logging.ContextLogger, app.Values) (*app.BuildResult, error) {
			return &app.BuildResult{}, nil
		},
		Caps: app.Capabilities{Relay: pluginRelayCaps{}},
	})
}

func TestRenderRelayPlanUsesTransportCapability(t *testing.T) {
	registerPluginRelay()
	node := panelstore.Node{
		ID:      1,
		Name:    "plugin-relay",
		IsRelay: true,
		GeneratedSecrets: map[string]string{
			"encryption_password": "enc",
			"plugin_secret":       "secret",
		},
	}
	route := panelstore.Route{
		ID: 5, Name: "plugin-route", RelayNodeID: node.ID, ExitNodeID: 2,
		TransportType: pluginRelayKind,
		Transport:     []byte(`{"url":"https://plugin.example.com","plugin_secret":"secret"}`),
		Enabled:       true,
	}
	result, err := RenderRelayPlan(node, RenderOptions{Routes: []panelstore.Route{route}, Nodes: []panelstore.Node{node, {ID: 2, Name: "exit", IsExit: true}}})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	files := fileMap(result.Files)
	compose := string(files["docker-compose.yml"].Data)
	if !strings.Contains(compose, "relay-route-5:") {
		t.Fatalf("compose missing plugin service:\n%s", compose)
	}
	caddy := string(files["Caddyfile"].Data)
	if !strings.Contains(caddy, "reverse_proxy relay-route-5:1234") {
		t.Fatalf("Caddyfile missing plugin upstream:\n%s", caddy)
	}
	if string(files["plugin.conf"].Data) != "domain=plugin.example.com\n" {
		t.Fatalf("plugin file = %q", files["plugin.conf"].Data)
	}
	if len(result.Steps) != 1 || result.Steps[0].Name != "plugin step" {
		t.Fatalf("steps = %+v", result.Steps)
	}
	if got := decoyRepoURL(route.TransportType, route.Transport); got != "" {
		t.Fatalf("decoy without repo = %q", got)
	}
	route.Transport = []byte(`{"url":"https://plugin.example.com","decoy_repo_url":"https://github.com/owner/repo"}`)
	if got := decoyRepoURL(route.TransportType, route.Transport); got == "" {
		t.Fatal("decoy repo was not picked from the route transport")
	}
}
