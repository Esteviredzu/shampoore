package provisioner

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
)

func decoyRelayNode() panelstore.Node {
	return panelstore.Node{
		ID:               1,
		Name:             "relay-decoy",
		SSHHost:          "203.0.113.1",
		SSHUser:          "root",
		SSHPort:          22,
		IsRelay:          true,
		GeneratedSecrets: secretsFor("relay"),
	}
}

func decoyRoute(repoURL string) panelstore.Route {
	transport := `{"server_url":"wss://ws.example.com","room":"room-1","password":"ws-test","sws_password":"ws-test"`
	if repoURL != "" {
		transport += fmt.Sprintf(`,"decoy_repo_url":%q`, repoURL)
	}
	transport += `}`
	return panelstore.Route{
		ID: 1, Name: "decoy-route", RelayNodeID: 1, ExitNodeID: 0,
		TransportType: TransportSWS, Transport: []byte(transport), Enabled: true,
	}
}

func decoyFilesFor(t *testing.T, p *Provisioner, node panelstore.Node, route panelstore.Route) []File {
	t.Helper()
	files, err := p.decoyFiles(context.Background(), node, []panelstore.Route{route}, []panelstore.Node{node})
	if err != nil {
		t.Fatalf("decoy files: %v", err)
	}
	return files
}

func TestDecoyFilesShipTheBuiltInSiteWithoutLink(t *testing.T) {
	p := New(&fakeStore{}, Options{})
	node := decoyRelayNode()
	files := decoyFilesFor(t, p, node, decoyRoute(""))
	got := fileMap(files)
	if _, ok := got["decoy/relay-route-1/index.html"]; !ok {
		t.Fatalf("the built-in site was not deployed: %+v", files)
	}
	if _, ok := got["decoy/relay-route-1/.keep"]; ok {
		t.Fatalf("an empty placeholder was deployed alongside the built-in site: %+v", files)
	}

	files, err := p.decoyFiles(context.Background(), panelstore.Node{ID: 2, Name: "exit", IsExit: true}, nil, nil)
	if err != nil || files != nil {
		t.Fatalf("exit decoy files = %+v, err=%v", files, err)
	}

	disabled := decoyRoute("https://github.com/owner/repo")
	disabled.Enabled = false
	files = decoyFilesFor(t, p, node, disabled)
	if len(files) != 0 {
		t.Fatalf("disabled decoy files = %+v", files)
	}
}

func TestDecoyFilesDownloadsSite(t *testing.T) {
	zipData := buildZipArchive(t, map[string]string{
		"repo-main/index.html": "<html>site</html>",
		"repo-main/app.js":     "console.log('x')",
	})
	srv := newDecoyHTTPServer(t, zipData, nil)

	p := New(&fakeStore{}, Options{HTTPClient: srv.Client()})
	files := decoyFilesFor(t, p, decoyRelayNode(), decoyRoute(srv.URL+"/owner/repo"))
	got := fileMap(files)
	if len(got) != 2 {
		t.Fatalf("files = %+v", got)
	}
	if _, ok := got["decoy/relay-route-1/index.html"]; !ok {
		t.Fatalf("missing decoy/relay-route-1/index.html in %+v", got)
	}
	if _, ok := got["decoy/relay-route-1/app.js"]; !ok {
		t.Fatalf("missing decoy/relay-route-1/app.js in %+v", got)
	}
}

func TestDeployNodeCleansOldDecoySite(t *testing.T) {
	zipData := buildZipArchive(t, map[string]string{
		"repo-main/index.html": "<html>site</html>",
	})
	srv := newDecoyHTTPServer(t, zipData, nil)

	relay := decoyRelayNode()
	route := decoyRoute(srv.URL + "/owner/repo")
	store := &fakeStore{nodes: []panelstore.Node{relay}, routes: []panelstore.Route{route}}
	remote := &fakeRemote{failOnce: map[string]bool{}}
	p := New(store, Options{
		LocalBinDir: writeFakeBinaries(t),
		HTTPClient:  srv.Client(),
		Dial:        func(context.Context, panelstore.Node) (Remote, error) { return remote, nil },
	})
	result, err := p.DeployNode(context.Background(), relay)
	if err != nil {
		t.Fatalf("deploy: %v", err)
	}
	if !result.Success {
		t.Fatalf("deploy result: %+v", result)
	}

	cleaned := false
	for _, cmd := range remote.commands {
		if strings.Contains(cmd, "rm -rf /opt/shampoore/decoy") {
			cleaned = true
		}
	}
	if !cleaned {
		t.Fatalf("deploy did not clean /opt/shampoore/decoy: %v", remote.commands)
	}

	uploaded := fileMap(remote.uploads)
	if _, ok := uploaded["decoy/relay-route-1/index.html"]; !ok {
		t.Fatalf("decoy site was not uploaded: %+v", uploaded)
	}
}

func TestDeployNodeUploadsTheBuiltInSiteWithoutLink(t *testing.T) {
	relay := decoyRelayNode()
	route := decoyRoute("")
	store := &fakeStore{nodes: []panelstore.Node{relay}, routes: []panelstore.Route{route}}
	remote := &fakeRemote{failOnce: map[string]bool{}}
	p := New(store, Options{
		LocalBinDir: writeFakeBinaries(t),
		Dial:        func(context.Context, panelstore.Node) (Remote, error) { return remote, nil },
	})
	if _, err := p.DeployNode(context.Background(), relay); err != nil {
		t.Fatalf("deploy: %v", err)
	}
	uploaded := fileMap(remote.uploads)
	for _, want := range []string{
		"decoy/relay-route-1/index.html",
		"decoy/relay-route-1/app.js",
		"decoy/relay-route-1/style.css",
	} {
		if _, ok := uploaded[want]; !ok {
			t.Fatalf("%s was not uploaded: %+v", want, uploaded)
		}
	}

	if _, ok := uploaded["decoy/relay-route-1/"+swsengine.FileName]; ok {
		t.Fatalf("the wire profile was uploaded into the decoy site: %+v", uploaded)
	}
}

func TestRenderRelayMountsDecoyDir(t *testing.T) {
	node := decoyRelayNode()
	route := decoyRoute("")
	files, err := RenderRelay(node, RenderOptions{Routes: []panelstore.Route{route}, Nodes: []panelstore.Node{node}})
	if err != nil {
		t.Fatal(err)
	}
	m := fileMap(files)
	compose := string(m["docker-compose.yml"].Data)
	for _, want := range []string{"./decoy/relay-route-1:/opt/shampoore/decoy:ro", "-decoy-dir", "/opt/shampoore/decoy"} {
		if !strings.Contains(compose, want) {
			t.Fatalf("compose missing %q:\n%s", want, compose)
		}
	}

	var parsed map[string]any
	if err := yaml.Unmarshal(m["docker-compose.yml"].Data, &parsed); err != nil {
		t.Fatalf("compose yaml: %v", err)
	}
	services, _ := parsed["services"].(map[string]any)
	relay, _ := services["relay-route-1"].(map[string]any)
	command, _ := relay["command"].([]any)
	var args []string
	for _, item := range command {
		args = append(args, strings.TrimSpace(item.(string)))
	}
	joined := strings.Join(args, " ")
	if !strings.Contains(joined, "-decoy-dir /opt/shampoore/decoy") {
		t.Fatalf("relay command = %q", joined)
	}

	caddy := string(m["Caddyfile"].Data)
	if !strings.Contains(caddy, "reverse_proxy 127.0.0.1:8787") || !strings.Contains(caddy, "ws.example.com") {
		t.Fatalf("Caddyfile must proxy sws domain to the loopback relay:\n%s", caddy)
	}
}
