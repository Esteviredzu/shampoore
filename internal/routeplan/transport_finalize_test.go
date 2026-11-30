package routeplan_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	lk "github.com/Esteviredzu/shampoore/internal/provider/livekit"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
)

func finalizeTestNodes() (routeplan.NodeSet, panelstore.RouteSubflow) {
	exit := panelstore.Node{ID: 4, Name: "exit", IsExit: true, GeneratedSecrets: map[string]string{"encryption_password": "exit-key"}}
	relay := panelstore.Node{ID: 5, Name: "relay", IsRelay: true, GeneratedSecrets: map[string]string{"encryption_password": "relay-key"}}
	return routeplan.NodeSet{exit.ID: exit, relay.ID: relay}, panelstore.RouteSubflow{Type: "livekit_datachannel", RelayNodeID: 5}
}

func transportOf(t *testing.T, settings app.Settings) map[string]any {
	t.Helper()
	var transport map[string]any
	if err := json.Unmarshal(settings.Transport, &transport); err != nil {
		t.Fatalf("decode transport: %v (%s)", err, settings.Transport)
	}
	return transport
}

func TestLiveKitRouteUsesPersonalRoomAfterMerge(t *testing.T) {
	nodes, subflow := finalizeTestNodes()
	route := panelstore.Route{
		ID: 13, Name: "lk", ExitNodeID: 4, RelayNodeID: 5, TransportType: "livekit_datachannel",
		Transport: json.RawMessage(`{"signal_url":"https://lk.example.com","room":"room-1","api_key":"k","api_secret":"s","livekit_api_key":"k","livekit_api_secret":"s"}`),
		UserID:    "route-13", Enabled: true,
	}
	subflow.Transport = route.Transport
	client, err := routeplan.ClientSettings(route, subflow, nodes, routeplan.Identity{UserID: "alice", EncryptionPassword: "alice-key"})
	if err != nil {
		t.Fatalf("client settings: %v", err)
	}
	clientTransport := transportOf(t, client)
	wantRoom := lk.RoomForUser("route-13", "alice")
	if clientTransport["room"] != wantRoom {
		t.Fatalf("client room = %v, want %v", clientTransport["room"], wantRoom)
	}
	if clientTransport["room_prefix"] != "route-13" {
		t.Fatalf("client room_prefix = %v", clientTransport["room_prefix"])
	}
	if clientTransport["signal_url"] != "wss://lk.example.com" {
		t.Fatalf("client signal_url = %v", clientTransport["signal_url"])
	}

	users := []auth.UserSpec{{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key", AllowedExits: []string{"4"}}}
	exitSettings, err := routeplan.ExitSettings(route, subflow, nodes, users)
	if err != nil {
		t.Fatalf("exit settings: %v", err)
	}
	exitTransport := transportOf(t, exitSettings)
	prefix := exitTransport["room_prefix"]
	if prefix != "route-13" {
		t.Fatalf("exit room_prefix = %v", prefix)
	}

	if lk.RoomForUser(prefix.(string), "alice") != wantRoom {
		t.Fatalf("exit room = %v, client room = %v", lk.RoomForUser(prefix.(string), "alice"), wantRoom)
	}
	if exitTransport["multiuser"] != true {
		t.Fatalf("exit multiuser = %v", exitTransport["multiuser"])
	}
}

func TestRawWSEmptyRoomIsFinalizedAndLinkParses(t *testing.T) {
	nodes, subflow := finalizeTestNodes()
	route := panelstore.Route{
		ID: 12, Name: "raw", ExitNodeID: 4, RelayNodeID: 5, TransportType: "raw_ws",
		Transport: json.RawMessage(`{"server_url":"https://ws.example.com","room":"","password":"p","raw_ws_password":"p"}`),
		UserID:    "route-12", Enabled: true,
	}
	subflow.Type = "raw_ws"
	subflow.Transport = route.Transport
	client, err := routeplan.ClientSettings(route, subflow, nodes, routeplan.Identity{UserID: "alice", EncryptionPassword: "alice-key"})
	if err != nil {
		t.Fatalf("client settings: %v", err)
	}
	transport := transportOf(t, client)
	if transport["room"] != "route-12" {
		t.Fatalf("room = %v", transport["room"])
	}
	if transport["server_url"] != "wss://ws.example.com" {
		t.Fatalf("server_url = %v", transport["server_url"])
	}
	link, err := app.EncodeURL(&client)
	if err != nil {
		t.Fatalf("encode link: %v", err)
	}
	parsed, err := app.ParseURL(link)
	if err != nil {
		t.Fatalf("parse link: %v (%s)", err, link)
	}
	if !strings.Contains(string(parsed.Transport), `"room":"route-12"`) {
		t.Fatalf("parsed transport lost the room: %s", parsed.Transport)
	}
}
