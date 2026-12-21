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

func TestCaddyfileStripsProxyBannerWithoutExposingTheProfile(t *testing.T) {
	caddy := renderCaddyfile(t, relaySite{
		Upstream:          "127.0.0.1:8787",
		Domains:           []string{"terminal.example.com"},
		StripProxyHeaders: true,
		Guard:             &capability.RelayHTTPGuard{AuthHeader: "Authorization", AuthPattern: "Credential=x/*"},
	})
	if strings.Contains(caddy, "ws-shape.json") {
		t.Fatalf("Caddyfile still routes the wire profile publicly:\n%s", caddy)
	}
	if !strings.Contains(caddy, "header >Via") {
		t.Fatalf("Caddyfile does not strip the Via banner:\n%s", caddy)
	}
	if !strings.Contains(caddy, "reverse_proxy 127.0.0.1:8787") {
		t.Fatalf("guarded Caddyfile lost the relay upstream:\n%s", caddy)
	}
}

func TestCaddyfileCatchAllProxyServesTheSite(t *testing.T) {
	caddy := renderCaddyfile(t, relaySite{
		Upstream:          "127.0.0.1:8787",
		Domains:           []string{"terminal.example.com"},
		StripProxyHeaders: true,
	})
	if !strings.Contains(caddy, "reverse_proxy 127.0.0.1:8787") {
		t.Fatalf("Caddyfile does not proxy the relay upstream:\n%s", caddy)
	}
	if strings.Contains(caddy, "ws-shape.json") {
		t.Fatalf("unguarded site still mentions the wire profile:\n%s", caddy)
	}
	if strings.Contains(caddy, `Content-Type "text/html`) {
		t.Fatalf("unguarded relay site must not serve a decoy 404 for every path:\n%s", caddy)
	}
}

func TestCaddyfileDoesNotStripViaForOtherTransports(t *testing.T) {
	caddy := renderCaddyfile(t, relaySite{
		Upstream: "minio:9000",
		Domains:  []string{"s3.example.com"},
		Guard:    &capability.RelayHTTPGuard{AuthHeader: "Authorization", AuthPattern: "Credential=x/*"},
	})
	if strings.Contains(caddy, "ws-shape.json") {
		t.Fatalf("guarded upstream must not mention the wire profile:\n%s", caddy)
	}
	if strings.Contains(caddy, "header >Via") {
		t.Fatalf("Via stripping must stay scoped to transports that ask for it:\n%s", caddy)
	}
}
