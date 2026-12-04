package provisioner

import (
	"bytes"
	"strings"
	"testing"
	"text/template"

	"github.com/Esteviredzu/shampoore/internal/capability"
)

func renderCaddyfile(t *testing.T, site relaySite) string {
	t.Helper()
	tmpl, err := template.New("").Option("missingkey=error").ParseFS(templateFS, "templates/relay/Caddyfile.tmpl")
	if err != nil {
		t.Fatalf("parse Caddyfile template: %v", err)
	}
	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, "Caddyfile.tmpl", relayData{Sites: []relaySite{site}}); err != nil {
		t.Fatalf("render Caddyfile: %v", err)
	}
	return buf.String()
}

func TestCaddyfileProxiesShapeEndpointThroughGuard(t *testing.T) {
	caddy := renderCaddyfile(t, relaySite{
		Upstream:      "relay-route-1:8787",
		Domains:       []string{"tunnel.example.com"},
		ShapeEndpoint: true,
		Guard:         &capability.RelayHTTPGuard{AuthHeader: "Authorization", AuthPattern: "Credential=x/*"},
	})
	if !strings.Contains(caddy, "handle /ws-shape.json") {
		t.Fatalf("guarded Caddyfile does not pass /ws-shape.json to the relay:\n%s", caddy)
	}
	if !strings.Contains(caddy, "reverse_proxy relay-route-1:8787") {
		t.Fatalf("guarded Caddyfile lost the relay upstream:\n%s", caddy)
	}
}

func TestCaddyfileCatchAllProxyServesShapeWithoutGuard(t *testing.T) {
	caddy := renderCaddyfile(t, relaySite{
		Upstream:      "relay-route-1:8787",
		Domains:       []string{"tunnel.example.com"},
		ShapeEndpoint: true,
	})
	if !strings.Contains(caddy, "reverse_proxy relay-route-1:8787") {
		t.Fatalf("Caddyfile does not proxy the relay upstream:\n%s", caddy)
	}
	if strings.Contains(caddy, "handle /ws-shape.json") {
		t.Fatalf("unguarded site should cover /ws-shape.json with the catch-all proxy:\n%s", caddy)
	}
	if strings.Contains(caddy, `Content-Type "text/html`) {
		t.Fatalf("unguarded relay site must not serve a decoy 404 for every path:\n%s", caddy)
	}
}

func TestCaddyfileDoesNotExposeShapeWithoutAdvert(t *testing.T) {
	caddy := renderCaddyfile(t, relaySite{
		Upstream: "minio:9000",
		Domains:  []string{"s3.example.com"},
		Guard:    &capability.RelayHTTPGuard{AuthHeader: "Authorization", AuthPattern: "Credential=x/*"},
	})
	if strings.Contains(caddy, "ws-shape.json") {
		t.Fatalf("guarded upstream without a shape endpoint must not proxy /ws-shape.json:\n%s", caddy)
	}
}
