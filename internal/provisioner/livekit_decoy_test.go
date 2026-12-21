package provisioner

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestLiveKitRouteDeploysTheBuiltInPortal(t *testing.T) {
	node := panelstore.Node{
		ID: 4, Name: "relay", IsRelay: true, NodeSecret: "relay-secret",
		GeneratedSecrets: secretsFor("relay"),
	}
	exit := panelstore.Node{ID: 5, Name: "exit", IsExit: true, NodeSecret: "exit-secret"}
	route := panelstore.Route{
		ID: 12, Name: "livekit", RelayNodeID: node.ID, ExitNodeID: exit.ID,
		TransportType: TransportLiveKit,
		Transport: json.RawMessage(`{"signal_url":"https://caller.example.com","room":"room-1",` +
			`"api_key":"relay-key","api_secret":"relay-secret","livekit_api_key":"relay-key","livekit_api_secret":"relay-secret"}`),
		Enabled: true,
	}

	p := New(&fakeStore{}, Options{})
	files, err := p.decoyFiles(context.Background(), node, []panelstore.Route{route}, []panelstore.Node{node, exit})
	if err != nil {
		t.Fatalf("decoy files: %v", err)
	}
	byName := map[string]File{}
	for _, file := range files {
		byName[file.Name] = file
	}
	index, ok := byName["decoy/relay-route-12/index.html"]
	if !ok {
		t.Fatalf("the built-in portal was not deployed: %v", names(files))
	}
	if !strings.Contains(string(index.Data), "KakaoCalls") {
		t.Fatalf("deployed index.html is not the conferencing portal:\n%s", index.Data)
	}
	for _, want := range []string{"decoy/relay-route-12/styles.css", "decoy/relay-route-12/app.js"} {
		if _, ok := byName[want]; !ok {
			t.Fatalf("built-in portal is missing %s: %v", want, names(files))
		}
	}
}

func TestSWSRouteDeploysTheBuiltInTerminal(t *testing.T) {
	node := decoyRelayNode()
	route := decoyRoute("")
	files, err := New(&fakeStore{}, Options{}).decoyFiles(context.Background(), node, []panelstore.Route{route}, []panelstore.Node{node})
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]File{}
	for _, file := range files {
		byName[file.Name] = file
	}
	index, ok := byName["decoy/relay-route-1/index.html"]
	if !ok {
		t.Fatalf("the built-in terminal was not deployed: %v", names(files))
	}
	page := string(index.Data)
	for _, want := range []string{"PulseMarkets", "style.css", "app.js"} {
		if !strings.Contains(page, want) {
			t.Fatalf("deployed index.html is missing %q", want)
		}
	}
	for _, want := range []string{"decoy/relay-route-1/app.js", "decoy/relay-route-1/style.css"} {
		if _, ok := byName[want]; !ok {
			t.Fatalf("built-in terminal is missing %s: %v", want, names(files))
		}
	}

	if _, ok := byName["decoy/relay-route-1/ws-shape.json"]; ok {
		t.Fatalf("the wire profile was deployed into the decoy site: %v", names(files))
	}
}

func TestLiveKitCaddyfileServesThePortalAndKeepsTheAPI(t *testing.T) {
	caddy := renderCaddyfile(t, relaySite{
		Upstream: "relay-route-12:7880",
		Domains:  []string{"caller.example.com"},
		Guard: &capability.RelayHTTPGuard{
			DecoyDir:    "relay-route-12",
			PassPaths:   []string{"/rtc", "/rtc/*", "/twirp/*"},
			BlockPaths:  []string{"/rtc/validate"},
			SanitizeIPs: true,
		},
	})

	for _, want := range []string{
		"reverse_proxy relay-route-12:7880",
		"@passthrough path /rtc /rtc/* /twirp/*",
		"header_up -CF-Connecting-IP",
		"header_up -X-Real-IP",
		"header_up X-Forwarded-For {remote_host}",
		"@blocked path /rtc/validate",
		`respond "Not Found" 404`,
		"root * /srv/decoy/relay-route-12",
		"try_files {path} /index.html",
		"file_server",
		"-Server",
	} {
		if !strings.Contains(caddy, want) {
			t.Fatalf("Caddyfile is missing %q:\n%s", want, caddy)
		}
	}
	if strings.Contains(caddy, "Alt-Svc") {
		t.Fatalf("Caddyfile advertises Alt-Svc:\n%s", caddy)
	}
}

func names(files []File) []string {
	out := make([]string, 0, len(files))
	for _, file := range files {
		out = append(out, file.Name)
	}
	return out
}
