package provisioner

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
)

func relayLoopbackPlan(t *testing.T) (compose, caddy string) {
	t.Helper()
	relay := panelstore.Node{ID: 4, Name: "relay", IsRelay: true, NodeSecret: "s", GeneratedSecrets: secretsFor("relay")}
	exit := panelstore.Node{ID: 5, Name: "exit", IsExit: true, NodeSecret: "e", GeneratedSecrets: secretsFor("exit")}
	routes := []panelstore.Route{
		{ID: 10, Name: "ws", RelayNodeID: 4, ExitNodeID: 5, TransportType: TransportSWS,
			Transport: json.RawMessage(`{"server_url":"https://ws.example.com","room":"tunnel-1","password":"p","sws_password":"p"}`), Enabled: true},
		{ID: 11, Name: "silo", RelayNodeID: 4, ExitNodeID: 5, TransportType: TransportSilo,
			Transport: json.RawMessage(`{"endpoint":"https://s3.example.com","access_key":"a","secret_key":"b","bucket":"c","encryption_password":"e"}`), Enabled: true},
		{ID: 12, Name: "jf", RelayNodeID: 4, ExitNodeID: 5, TransportType: "jellyfin",
			Transport: json.RawMessage(`{"url":"https://jf.example.com","secret":"jfsec","jellyfin_secret":"jfsec"}`), Enabled: true},
	}
	res, err := RenderRelayPlan(relay, RenderOptions{Routes: routes, Nodes: []panelstore.Node{relay, exit}})
	if err != nil {
		t.Fatalf("render relay plan: %v", err)
	}
	files := fileMap(res.Files)
	return string(files["docker-compose.yml"].Data), string(files["Caddyfile"].Data)
}

var caddyUpstreamRx = regexp.MustCompile(`reverse_proxy (127\.0\.0\.1:[0-9]+)`)

func TestEveryCaddyUpstreamIsAPublishedLoopbackPort(t *testing.T) {
	compose, caddy := relayLoopbackPlan(t)

	upstreams := caddyUpstreamRx.FindAllStringSubmatch(caddy, -1)
	if len(upstreams) == 0 {
		t.Fatalf("Caddyfile has no loopback upstream:\n%s", caddy)
	}
	for _, match := range upstreams {
		addr := match[1]
		published := `"` + addr + `:`
		if !strings.Contains(compose, published) {
			t.Fatalf("Caddy dials %s but no service publishes it:\n--- compose ---\n%s", addr, compose)
		}
	}
}

func TestContainerServicesListenOnAllInterfaces(t *testing.T) {
	compose, _ := relayLoopbackPlan(t)

	if !strings.Contains(compose, "- \":8787\"") {
		t.Fatalf("sws relay does not listen on all interfaces:\n%s", compose)
	}

	if !strings.Contains(compose, "- \":8097\"") {
		t.Fatalf("jellyfin broker does not listen on all interfaces:\n%s", compose)
	}
	if strings.Contains(compose, "127.0.0.1:8097\"") && strings.Contains(compose, "-jellyfin-listen") &&
		!strings.Contains(compose, "- \":8097\"") {
		t.Fatalf("jellyfin broker is bound to container loopback:\n%s", compose)
	}

	if !strings.Contains(compose, `--address ":9000"`) {
		t.Fatalf("silo does not listen on all interfaces:\n%s", compose)
	}
}

func TestJellyfinBrokerDialsTheMediaServerByName(t *testing.T) {
	compose, _ := relayLoopbackPlan(t)

	if !strings.Contains(compose, "-jellyfin-upstream") {
		t.Fatalf("broker has no upstream flag:\n%s", compose)
	}
	if strings.Contains(compose, "http://127.0.0.1:8096") {
		t.Fatalf("broker dials container loopback instead of the media service:\n%s", compose)
	}
	if !strings.Contains(compose, "http://relay-route-12:8096") {
		t.Fatalf("broker does not dial the media service by name:\n%s", compose)
	}
}
