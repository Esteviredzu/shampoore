package provisioner

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
)

func standaloneNodes() (panelstore.Node, panelstore.Node) {
	relay := panelstore.Node{
		ID: 1, Name: "relay-1", IsRelay: true, NodeSecret: "relay-secret",
		GeneratedSecrets: secretsFor("relay"),
	}
	exit := panelstore.Node{
		ID: 2, Name: "exit-1", IsExit: true, NodeSecret: "exit-secret",
		GeneratedSecrets: secretsFor("exit"),
	}
	return relay, exit
}

func configTransport(t *testing.T, files []File, name string) map[string]any {
	t.Helper()
	m := fileMap(files)
	file, ok := m[name]
	if !ok {
		t.Fatalf("missing %s in %v", name, m)
	}
	var cfg map[string]any
	if err := json.Unmarshal(file.Data, &cfg); err != nil {
		t.Fatalf("decode %s: %v", name, err)
	}
	tr, _ := cfg["transport"].(map[string]any)
	if tr == nil {
		t.Fatalf("%s has no transport: %s", name, file.Data)
	}
	return tr
}

func TestStandaloneSaaSRouteWithoutRelay(t *testing.T) {
	_, exit := standaloneNodes()
	route := panelstore.Route{
		ID: 7, Name: "yandex-direct", ExitNodeID: exit.ID, TransportType: "yandex",
		Transport: []byte(`{"hash":"0123456789abcdef0123456789abcdef"}`),
		UserID:    "route-7", Enabled: true,
	}
	files, err := RenderExit(exit, []panelstore.Route{route}, []panelstore.Node{exit}, RenderOptions{PanelURL: "https://panel.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	server := configTransport(t, files, "configs/route-7.json")
	if server["hash"] != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("server hash = %v", server["hash"])
	}
	if server["multiuser"] != true {
		t.Fatalf("server multiuser = %v", server["multiuser"])
	}
	if users, _ := server["users"].([]any); len(users) != 0 {
		t.Fatalf("server users = %#v, want no users when the panel has none", server["users"])
	}
	if !strings.Contains(string(mustFile(t, files, "configs/route-7.json").Data), `"enabled": true`) {
		t.Fatal("exit config is not marked enabled")
	}

	client, err := routeplan.RouteSettings(route, routeplan.NodeSet{exit.ID: exit}, nil, routeplan.Identity{UserID: "route-7"}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	var clientTransport map[string]any
	if err := json.Unmarshal(client.Transport, &clientTransport); err != nil {
		t.Fatal(err)
	}
	if clientTransport["hash"] != server["hash"] {
		t.Fatalf("client/server hash mismatch: %v / %v", clientTransport["hash"], server["hash"])
	}
	if _, ok := fileMap(files)["docker-compose.yml"]; !ok {
		t.Fatal("exit compose missing")
	}
}

func TestStandaloneExitIncludesAllActiveUsers(t *testing.T) {
	_, exit := standaloneNodes()
	route := panelstore.Route{
		ID: 7, Name: "yandex-direct", ExitNodeID: exit.ID, TransportType: "yandex",
		Transport: []byte(`{"hash":"0123456789abcdef0123456789abcdef"}`),
		UserID:    "route-7", Enabled: true,
	}
	alice := panelstore.User{ID: "alice", Name: "Alice", Enabled: true, AllowedRouteIDs: []int64{route.ID}}
	other := panelstore.User{ID: "bob", Name: "Bob", Enabled: true, AllowedRouteIDs: []int64{route.ID + 1}}
	disabled := panelstore.User{ID: "carol", Name: "Carol", Enabled: false}
	files, err := RenderExit(exit, []panelstore.Route{route}, []panelstore.Node{exit}, RenderOptions{
		PanelURL: "https://panel.example.com",
		Users:    []panelstore.User{alice, other, disabled},
	})
	if err != nil {
		t.Fatal(err)
	}
	users, _ := configTransport(t, files, "configs/route-7.json")["users"].([]any)
	if len(users) != 2 {
		t.Fatalf("users = %#v, want alice and bob", users)
	}
	seen := map[string]bool{}
	for _, item := range users {
		obj, _ := item.(map[string]any)
		seen[obj["user_id"].(string)] = true
	}
	if seen["route-7"] || !seen["alice"] || !seen["bob"] || seen["carol"] {
		t.Fatalf("users = %#v", users)
	}
}

func TestStandaloneSelfHostedRelayEndpoint(t *testing.T) {
	relay, exit := standaloneNodes()
	route := panelstore.Route{
		ID: 8, Name: "raw-relay", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportRawWS, Transport: testTransport(TransportRawWS, "ws.example.com"), UserID: "route-8", Enabled: true,
	}
	client, err := routeplan.RouteSettings(route, routeplan.NodeSet{relay.ID: relay, exit.ID: exit}, nil, routeplan.Identity{UserID: "route-8"}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	var clientTransport map[string]any
	_ = json.Unmarshal(client.Transport, &clientTransport)
	if clientTransport["server_url"] != "wss://ws.example.com" {
		t.Fatalf("client endpoint = %v", clientTransport["server_url"])
	}
	server, err := routeplan.RouteSettings(route, routeplan.NodeSet{relay.ID: relay, exit.ID: exit}, nil, routeplan.Identity{}, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	var serverTransport map[string]any
	_ = json.Unmarshal(server.Transport, &serverTransport)
	if serverTransport["server_url"] != clientTransport["server_url"] {
		t.Fatalf("server endpoint = %v", serverTransport["server_url"])
	}

	relayFiles, err := RenderRelayPlan(relay, RenderOptions{PanelURL: "https://panel.example.com", Routes: []panelstore.Route{route}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := fileMap(relayFiles.Files)["docker-compose.yml"]; !ok {
		t.Fatal("relay compose missing")
	}
}

func TestRenderRelayOnlyActiveRouteTransports(t *testing.T) {
	relay, exit := standaloneNodes()
	raw := panelstore.Route{
		ID: 10, Name: "raw-only", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportRawWS, Transport: testTransport(TransportRawWS, "ws.example.com"), Enabled: true,
	}
	silo := panelstore.Route{
		ID: 11, Name: "silo-only", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportSilo, Transport: testTransport(TransportSilo, "s3.example.com"), Enabled: true,
	}
	result, err := RenderRelayPlan(relay, RenderOptions{
		PanelURL: "https://panel.example.com",
		Routes:   []panelstore.Route{raw, silo},
		Nodes:    []panelstore.Node{relay, exit},
	})
	if err != nil {
		t.Fatal(err)
	}
	compose := string(mustFile(t, result.Files, "docker-compose.yml").Data)
	if !strings.Contains(compose, "relay-route-10:") || !strings.Contains(compose, "relay-route-11:") {
		t.Fatalf("active relay compose = %s", compose)
	}
	raw.Enabled = false
	silo.Enabled = false
	result, err = RenderRelayPlan(relay, RenderOptions{
		PanelURL: "https://panel.example.com",
		Routes:   []panelstore.Route{raw, silo},
		Nodes:    []panelstore.Node{relay, exit},
	})
	if err != nil {
		t.Fatal(err)
	}
	compose = string(mustFile(t, result.Files, "docker-compose.yml").Data)
	if strings.Contains(compose, "relay-route-10") || strings.Contains(compose, "relay-route-11") {
		t.Fatalf("inactive relay compose = %s", compose)
	}
}

func TestMultiRouteSaaSandRelayCleansUp(t *testing.T) {
	relay, exit := standaloneNodes()
	route := panelstore.Route{
		ID: 9, Name: "multi-standalone", ExitNodeID: exit.ID, TransportType: "multi",
		MultiStrategy: "bond", UserID: "route-9", Enabled: true,
		Transports: []panelstore.RouteSubflow{
			{Type: TransportRawWS, Transport: testTransport(TransportRawWS, "ws.example.com"), RelayNodeID: relay.ID},
			{Type: "yandex", Transport: []byte(`{"hash":"0123456789abcdef0123456789abcdef"}`)},
		},
	}
	files, err := RenderExit(exit, []panelstore.Route{route}, []panelstore.Node{relay, exit}, RenderOptions{PanelURL: "https://panel.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	server := configTransport(t, files, "configs/route-9.json")
	children, _ := server["transports"].([]any)
	if len(children) != 2 {
		t.Fatalf("multi transports = %v", server["transports"])
	}
	relayFiles, err := RenderRelayPlan(relay, RenderOptions{PanelURL: "https://panel.example.com", Routes: []panelstore.Route{route}})
	if err != nil {
		t.Fatal(err)
	}
	compose := string(mustFile(t, relayFiles.Files, "docker-compose.yml").Data)
	if !strings.Contains(compose, "relay") || strings.Contains(compose, "yandex") {
		t.Fatalf("relay compose = %s", compose)
	}

	route.Enabled = false
	emptyExit, err := RenderExit(exit, []panelstore.Route{route}, []panelstore.Node{relay, exit}, RenderOptions{PanelURL: "https://panel.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := fileMap(emptyExit)["configs/route-9.json"]; ok {
		t.Fatal("disabled route config still rendered")
	}
	emptyRelay, err := RenderRelayPlan(relay, RenderOptions{PanelURL: "https://panel.example.com", Routes: []panelstore.Route{route}})
	if err != nil {
		t.Fatal(err)
	}
	emptyCompose := string(mustFile(t, emptyRelay.Files, "docker-compose.yml").Data)
	if strings.Contains(emptyCompose, "relay:") {
		t.Fatalf("disabled route still renders relay services: %s", emptyCompose)
	}
}

func mustFile(t *testing.T, files []File, name string) File {
	t.Helper()
	m := fileMap(files)
	file, ok := m[name]
	if !ok {
		t.Fatalf("missing %s", name)
	}
	return file
}
