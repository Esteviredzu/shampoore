package routeplan_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
	_ "github.com/Esteviredzu/shampoore/internal/transport/yandex"
)

func TestYandexExportAndSubscriptionLinksStayConsistent(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef"
	exit := panelstore.Node{
		ID: 4, Name: "exit", IsExit: true,
		GeneratedSecrets: map[string]string{"encryption_password": "inbound-key"},
	}

	route := panelstore.Route{
		ID: 12, Name: "yandex-direct", ExitNodeID: exit.ID,
		TransportType: "yandex",
		Transport: json.RawMessage(fmt.Sprintf(`{
			"hash":%q,
			"board_url":"https://boards.yandex.ru/guest/?hash=%s",
			"exit_node_id":"99",
			"multiuser":true,
			"users":[{"user_id":"route-12","encryption_password":"service-key"},{"user_id":"alice","encryption_password":"alice-key"}]
		}`, hash, hash)),
		UserID: "route-12", Enabled: true,
	}
	nodes := routeplan.NodeSet{exit.ID: exit}
	subflow := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport}

	cases := []routeplan.Identity{
		{UserID: "route-12", EncryptionPassword: "service-key"},
		{UserID: "alice", EncryptionPassword: "alice-key"},
	}
	for _, identity := range cases {
		settings, err := routeplan.ClientSettings(route, subflow, nodes, identity)
		if err != nil {
			t.Fatalf("%s client settings: %v", identity.UserID, err)
		}
		link, err := app.EncodeURL(&settings)
		if err != nil {
			t.Fatalf("%s encode: %v", identity.UserID, err)
		}
		parsed, err := app.ParseURL(link)
		if err != nil {
			t.Fatalf("%s parse: %v", identity.UserID, err)
		}
		assertTransportField(t, parsed.Transport, "hash", hash)
		var tr map[string]any
		if err := json.Unmarshal(parsed.Transport, &tr); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"users", "multiuser", "exit_node_id", "encryption_password"} {
			if _, ok := tr[key]; ok {
				t.Fatalf("%s link kept %q: %v", identity.UserID, key, tr)
			}
		}
		if parsed.UserID != identity.UserID || parsed.EncryptionPassword != identity.EncryptionPassword {
			t.Fatalf("%s identity = %q/%q", identity.UserID, parsed.UserID, parsed.EncryptionPassword)
		}
		if parsed.ExitNodeID != "4" {
			t.Fatalf("%s exit id = %q, want 4", identity.UserID, parsed.ExitNodeID)
		}
	}
}

func TestYandexRouteSettingsAndLinkRoundTrip(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef"
	exit := panelstore.Node{
		ID: 4, Name: "exit", IsExit: true,
		GeneratedSecrets: map[string]string{"encryption_password": "pipe-password"},
	}
	route := panelstore.Route{
		ID: 12, Name: "yandex-direct", ExitNodeID: exit.ID,
		TransportType: "yandex",
		Transport:     json.RawMessage(fmt.Sprintf(`{"hash":%q}`, hash)),
		UserID:        "route-12", Enabled: true,
	}
	nodes := routeplan.NodeSet{exit.ID: exit}
	subflow := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport}

	client, err := routeplan.ClientSettings(route, subflow, nodes, routeplan.Identity{UserID: route.UserID})
	if err != nil {
		t.Fatalf("client settings: %v", err)
	}
	if client.UserID != route.UserID || client.ExitNodeID != fmt.Sprintf("%d", exit.ID) {
		t.Fatalf("client identity = %+v", client)
	}
	if client.EncryptionPassword != "pipe-password" {
		t.Fatalf("client password = %q", client.EncryptionPassword)
	}
	link, err := app.EncodeURL(&client)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	parsed, err := app.ParseURL(link)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	assertTransportField(t, parsed.Transport, "hash", hash)
	if parsed.UserID != route.UserID || parsed.ExitNodeID != client.ExitNodeID {
		t.Fatalf("parsed identity = %+v", parsed)
	}

	users := []auth.UserSpec{{
		UserID: route.UserID, Enabled: true,
		AllowedExits: []string{fmt.Sprintf("%d", exit.ID)},
	}}
	server, err := routeplan.ExitSettings(route, subflow, nodes, users)
	if err != nil {
		t.Fatalf("exit settings: %v", err)
	}
	var serverTransport map[string]any
	if err := json.Unmarshal(server.Transport, &serverTransport); err != nil {
		t.Fatalf("decode server transport: %v", err)
	}
	if serverTransport["hash"] != hash {
		t.Fatalf("server hash = %v", serverTransport["hash"])
	}
	if serverTransport["multiuser"] != true {
		t.Fatalf("server multiuser = %v", serverTransport["multiuser"])
	}
	gotUsers, _ := serverTransport["users"].([]any)
	if len(gotUsers) != 1 {
		t.Fatalf("server users = %#v, want one", serverTransport["users"])
	}
}
