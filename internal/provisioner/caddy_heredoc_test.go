package provisioner

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestRelayCaddyfileHeredocSyntaxForSiloAndRawWS(t *testing.T) {
	node := panelstore.Node{
		ID:               1,
		Name:             "relay-caddy",
		IsRelay:          true,
		NodeSecret:       "relay-secret",
		GeneratedSecrets: secretsFor("relay"),
	}
	exit := panelstore.Node{ID: 2, Name: "exit", IsExit: true, NodeSecret: "exit-secret"}
	routes := []panelstore.Route{
		{ID: 10, Name: "raw", RelayNodeID: node.ID, ExitNodeID: exit.ID,
			TransportType: TransportRawWS, Transport: testTransport(TransportRawWS, "ws.example.com"), Enabled: true},
		{ID: 11, Name: "silo", RelayNodeID: node.ID, ExitNodeID: exit.ID,
			TransportType: TransportSilo, Transport: testTransport(TransportSilo, "s3.example.com"), Enabled: true},
	}
	result, err := RenderRelayPlan(node, RenderOptions{Routes: routes, Nodes: []panelstore.Node{node, exit}})
	if err != nil {
		t.Fatalf("render relay plan: %v", err)
	}
	file, ok := fileMap(result.Files)["Caddyfile"]
	if !ok {
		t.Fatal("relay plan has no Caddyfile")
	}
	caddy := string(file.Data)

	if !strings.Contains(caddy, "reverse_proxy relay-route-10:8787") {
		t.Fatalf("Caddyfile lost the raw_ws upstream:\n%s", caddy)
	}
	if !strings.Contains(caddy, "reverse_proxy relay-route-11:9000") {
		t.Fatalf("Caddyfile lost the silo upstream:\n%s", caddy)
	}
	if !strings.Contains(caddy, "header_up Accept-Encoding identity") {
		t.Fatalf("guarded S3 proxy must force identity encoding:\n%s", caddy)
	}
	assertCaddyHeredoc(t, caddy)
	runCaddyAdapt(t, caddy)
}

func assertCaddyHeredoc(t *testing.T, caddy string) {
	t.Helper()
	lines := strings.Split(caddy, "\n")
	opening := -1
	indent := ""
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !strings.Contains(trimmed, "<<HTML") {
			continue
		}

		if trimmed != "respond <<HTML" {
			t.Fatalf("heredoc opening line must end with the marker (status goes after the closing marker): %q", line)
		}
		opening = i
		indent = line[:len(line)-len(strings.TrimLeft(line, "\t"))]
		break
	}
	if opening < 0 {
		t.Fatalf("guarded Caddyfile has no respond heredoc:\n%s", caddy)
	}

	closingPattern := regexp.MustCompile(`^` + regexp.QuoteMeta(indent) + `HTML 404$`)
	closing := -1
	for i := opening + 1; i < len(lines); i++ {
		if closingPattern.MatchString(lines[i]) {
			closing = i
			break
		}
		if strings.TrimSpace(lines[i]) == "HTML" || strings.HasPrefix(strings.TrimSpace(lines[i]), "HTML ") {
			t.Fatalf("heredoc closing marker must carry the 404 status: %q", lines[i])
		}
	}
	if closing < 0 {
		t.Fatalf("heredoc closing marker %q HTML 404 was not found:\n%s", indent, caddy)
	}
	body := strings.Join(lines[opening+1:closing], "\n")
	if !strings.Contains(body, "<!doctype html>") || !strings.Contains(body, "</html>") {
		t.Fatalf("heredoc body is incomplete:\n%s", body)
	}
}

func runCaddyAdapt(t *testing.T, caddyfile string) {
	t.Helper()
	caddy, err := exec.LookPath("caddy")
	if err != nil {
		t.Log("caddy is not in PATH; skipping caddy adapt validation")
		return
	}
	path := filepath.Join(t.TempDir(), "Caddyfile")
	if err := os.WriteFile(path, []byte(caddyfile), 0o600); err != nil {
		t.Fatalf("write Caddyfile: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, caddy, "adapt", "--config", path, "--adapter", "caddyfile").CombinedOutput()
	if err != nil {
		t.Fatalf("caddy adapt failed: %v\n%s\n--- Caddyfile ---\n%s", err, out, caddyfile)
	}
}
