package provisioner

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	lk "github.com/Esteviredzu/shampoore/internal/provider/livekit"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
)

func TestLiveKitRelayConfigConsistency(t *testing.T) {
	relayNode := panelstore.Node{
		ID: 4, Name: "relay", IsRelay: true, NodeSecret: "relay-secret",
		GeneratedSecrets: secretsFor("relay"),
	}
	exit := panelstore.Node{ID: 5, Name: "exit", IsExit: true, NodeSecret: "exit-secret", GeneratedSecrets: secretsFor("exit")}
	nodes := []panelstore.Node{relayNode, exit}
	route := panelstore.Route{
		ID: 12, Name: "livekit", RelayNodeID: relayNode.ID, ExitNodeID: exit.ID,
		TransportType: TransportLiveKit,
		Transport: json.RawMessage(`{"signal_url":"https://lk.example.com","room":"room-1",` +
			`"api_key":"relay-key","api_secret":"relay-secret","livekit_api_key":"relay-key","livekit_api_secret":"relay-secret"}`),
		UserID: "route-12", Enabled: true,
	}
	routes := []panelstore.Route{route}

	relayResult, err := RenderRelayPlan(relayNode, RenderOptions{Routes: routes, Nodes: nodes})
	if err != nil {
		t.Fatalf("render relay: %v", err)
	}
	files := fileMap(relayResult.Files)
	caddy := string(files["Caddyfile"].Data)
	if !strings.Contains(caddy, "reverse_proxy 127.0.0.1:7880") {
		t.Fatalf("Caddyfile has no LiveKit WS upstream:\n%s", caddy)
	}
	compose := string(files["docker-compose.yml"].Data)
	for _, want := range []string{
		"relay-route-12:",
		"livekit/livekit-server",
		"./livekit-relay-route-12.yaml",
		"caddy_data:/turn-certs:ro",
		"LIVEKIT_TURN_CERT",
		"LIVEKIT_TURN_ENABLED=false",
	} {
		if !strings.Contains(compose, want) {
			t.Fatalf("relay compose missing %q:\n%s", want, compose)
		}
	}

	if !strings.Contains(compose, "network_mode: host") {
		t.Fatalf("relay compose does not use host networking:\n%s", compose)
	}
	for _, unwanted := range []string{"5349:5349", `"7881:`, `"7882:7882`} {
		if strings.Contains(compose, unwanted) {
			t.Fatalf("relay compose still publishes %q under host networking:\n%s", unwanted, compose)
		}
	}
	if !strings.Contains(compose, "volumes:\n  caddy_data:") {
		t.Fatalf("relay compose does not declare the caddy_data volume:\n%s", compose)
	}
	yamlFile, ok := files["livekit-relay-route-12.yaml"]
	if !ok {
		t.Fatalf("livekit config file is missing: %v", files)
	}
	yaml := string(yamlFile.Data)
	for _, want := range []string{
		"port: 7880",
		"tcp_port: 7881",
		"udp_port: 7882",
		`"relay-key": "relay-secret"`,

		"turn:",
		"enabled: true",
		"tls_port: 5349",
		"domain: lk.example.com",
	} {
		if !strings.Contains(yaml, want) {
			t.Fatalf("livekit yaml missing %q:\n%s", want, yaml)
		}
	}

	if strings.Contains(yaml, "turn_udp") || strings.Contains(yaml, "\n  udp_port: 3478") {
		t.Fatalf("livekit yaml enables TURN/UDP:\n%s", yaml)
	}
	localResult, err := RenderRelayPlan(relayNode, RenderOptions{Routes: routes, Nodes: nodes, LocalRelay: true})
	if err != nil {
		t.Fatalf("render local relay: %v", err)
	}
	localCompose := string(fileMap(localResult.Files)["docker-compose.yml"].Data)

	if !strings.Contains(localCompose, "network_mode: host") {
		t.Fatalf("local LiveKit does not use host networking:\n%s", localCompose)
	}
	if strings.Contains(localCompose, "  caddy:") {
		t.Fatalf("a local relay must not start Caddy:\n%s", localCompose)
	}

	users := []panelstore.User{
		{ID: "route-12", Name: "service", IsService: true, Enabled: true, EncryptionPassword: "service-key", AllowedRouteIDs: []int64{route.ID}},
		{ID: "alice", Name: "Alice", Enabled: true, EncryptionPassword: "alice-key", AllowedRouteIDs: []int64{route.ID}},
	}
	exitFiles, err := RenderExit(exit, routes, nodes, RenderOptions{PanelURL: "https://panel.example.com", Users: users})
	if err != nil {
		t.Fatalf("render exit: %v", err)
	}
	configFile, ok := fileMap(exitFiles)["configs/route-12.json"]
	if !ok {
		t.Fatal("exit config route-12.json was not rendered")
	}
	var exitSettings app.Settings
	if err := json.Unmarshal(configFile.Data, &exitSettings); err != nil {
		t.Fatalf("decode exit settings: %v", err)
	}
	var exitTransport struct {
		SignalURL  string          `json:"signal_url"`
		RoomPrefix string          `json:"room_prefix"`
		APIKey     string          `json:"api_key"`
		APISecret  string          `json:"api_secret"`
		Multiuser  bool            `json:"multiuser"`
		Users      []auth.UserSpec `json:"users"`
	}
	if err := json.Unmarshal(exitSettings.Transport, &exitTransport); err != nil {
		t.Fatalf("decode exit transport: %v", err)
	}
	if exitTransport.SignalURL != "wss://lk.example.com" {
		t.Fatalf("exit signal_url = %q", exitTransport.SignalURL)
	}
	if exitTransport.RoomPrefix != "route-12" || !exitTransport.Multiuser {
		t.Fatalf("exit prefix/multiuser = %q/%v", exitTransport.RoomPrefix, exitTransport.Multiuser)
	}
	if exitTransport.APIKey != "relay-key" || exitTransport.APISecret != "relay-secret" {
		t.Fatalf("exit credentials = %q/%q", exitTransport.APIKey, exitTransport.APISecret)
	}
	if len(exitTransport.Users) != 2 {
		t.Fatalf("exit users = %+v", exitTransport.Users)
	}

	nodesByID := routeplan.NewNodeSet(nodes)
	subflow := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport, RelayNodeID: route.RelayNodeID}
	client, err := routeplan.ClientSettings(route, subflow, nodesByID, routeplan.Identity{UserID: "alice", EncryptionPassword: "alice-key"})
	if err != nil {
		t.Fatalf("client settings: %v", err)
	}
	var clientTransport struct {
		SignalURL  string `json:"signal_url"`
		Room       string `json:"room"`
		RoomPrefix string `json:"room_prefix"`
		APIKey     string `json:"api_key"`
		APISecret  string `json:"api_secret"`
	}
	if err := json.Unmarshal(client.Transport, &clientTransport); err != nil {
		t.Fatalf("decode client transport: %v", err)
	}
	wantRoom := lk.RoomForUser(exitTransport.RoomPrefix, "alice")
	if clientTransport.Room != wantRoom {
		t.Fatalf("client room = %q, want %q", clientTransport.Room, wantRoom)
	}
	if clientTransport.SignalURL != "wss://lk.example.com" {
		t.Fatalf("client signal_url = %q", clientTransport.SignalURL)
	}
	if clientTransport.APIKey != exitTransport.APIKey || clientTransport.APISecret != exitTransport.APISecret {
		t.Fatalf("client/exit credentials differ: %q/%q vs %q/%q",
			clientTransport.APIKey, clientTransport.APISecret, exitTransport.APIKey, exitTransport.APISecret)
	}
}
