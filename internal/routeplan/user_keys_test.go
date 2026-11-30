package routeplan_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
)

func TestClientSettingsUsePerUserEncryptionPassword(t *testing.T) {
	exit := panelstore.Node{
		ID: 11, Name: "exit", IsExit: true,
		GeneratedSecrets: map[string]string{"encryption_password": "route-key"},
	}
	relay := panelstore.Node{ID: 12, Name: "relay", IsRelay: true,
		GeneratedSecrets: map[string]string{"encryption_password": "route-key"}}
	route := panelstore.Route{
		ID: 21, Name: "raw", ExitNodeID: exit.ID, RelayNodeID: relay.ID,
		TransportType: "raw_ws",
		Transport:     json.RawMessage(`{"server_url":"wss://raw.example.com","room":"room","password":"room-pass","encryption_password":"route-key"}`),
		UserID:        "route-21",
	}
	nodes := routeplan.NodeSet{exit.ID: exit, relay.ID: relay}
	subflow := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport, RelayNodeID: relay.ID}

	userSettings, err := routeplan.ClientSettings(route, subflow, nodes, routeplan.Identity{
		UserID: "alice", EncryptionPassword: "alice-key",
	})
	if err != nil {
		t.Fatalf("client settings: %v", err)
	}
	if userSettings.UserID != "alice" || userSettings.EncryptionPassword != "alice-key" {
		t.Fatalf("user settings = %q/%q", userSettings.UserID, userSettings.EncryptionPassword)
	}
	var userTransport map[string]any
	if err := json.Unmarshal(userSettings.Transport, &userTransport); err != nil {
		t.Fatalf("decode user transport: %v", err)
	}
	if _, ok := userTransport["encryption_password"]; ok {
		t.Fatalf("route inbound key leaked into the client transport: %v", userTransport)
	}

	if _, err := routeplan.ClientSettings(route, subflow, nodes, routeplan.Identity{}); err == nil {
		t.Fatal("client settings without a real user identity must fail")
	}
}

func TestClientTransportUserIDCannotBeOverriddenByRoute(t *testing.T) {
	exit := panelstore.Node{
		ID: 31, Name: "exit", IsExit: true,
		GeneratedSecrets: map[string]string{"encryption_password": "route-key"},
	}
	cases := []struct {
		kind      string
		transport string
	}{
		{
			kind: "jellyfin",
			transport: `{"url":"https://media.example.com","secret":"media-secret",` +
				`"user_id":"route-31","multiuser":true,"users":[{"user_id":"route-31","encryption_password":"route-key"}]}`,
		},
		{
			kind: "silo",
			transport: `{"endpoint":"https://s3.example.com","bucket":"bucket","access_key":"ak","secret_key":"sk",` +
				`"user_id":"route-31","encryption_password":"route-key","multiuser":true}`,
		},
	}
	nodes := routeplan.NodeSet{exit.ID: exit}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.kind, func(t *testing.T) {
			route := panelstore.Route{
				ID: 31, Name: tc.kind, ExitNodeID: exit.ID,
				TransportType: tc.kind,
				Transport:     json.RawMessage(tc.transport),
				UserID:        "route-31", Enabled: true,
			}
			subflow := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport}
			settings, err := routeplan.ClientSettings(route, subflow, nodes, routeplan.Identity{
				UserID: "alice", EncryptionPassword: "alice-key",
			})
			if err != nil {
				t.Fatalf("client settings: %v", err)
			}
			if settings.UserID != "alice" || settings.EncryptionPassword != "alice-key" {
				t.Fatalf("settings identity = %q/%q", settings.UserID, settings.EncryptionPassword)
			}
			var tr map[string]any
			if err := json.Unmarshal(settings.Transport, &tr); err != nil {
				t.Fatalf("decode transport: %v", err)
			}
			if tr["user_id"] != "alice" {
				t.Fatalf("transport user_id = %v, want alice (%v)", tr["user_id"], tr)
			}
			for _, key := range []string{"users", "multiuser", "encryption_password"} {
				if _, ok := tr[key]; ok {
					t.Fatalf("client transport kept %q: %v", key, tr)
				}
			}
		})
	}
}

func TestMultiSettingsCarryPerUserKeyAndExitUsers(t *testing.T) {
	exit := panelstore.Node{
		ID: 31, Name: "exit", IsExit: true,
		GeneratedSecrets: map[string]string{"encryption_password": "route-key"},
	}
	relay := panelstore.Node{ID: 32, Name: "relay", IsRelay: true,
		GeneratedSecrets: map[string]string{"encryption_password": "route-key"}}
	route := panelstore.Route{
		ID: 41, Name: "multi", ExitNodeID: exit.ID,
		TransportType: "multi", MultiStrategy: "bond",
		Transports: []panelstore.RouteSubflow{
			{Type: "raw_ws", RelayNodeID: relay.ID, Transport: json.RawMessage(`{"server_url":"wss://a.example.com","room":"a","password":"a-pass"}`)},
			{Type: "silo", RelayNodeID: relay.ID, Transport: json.RawMessage(`{"endpoint":"https://b.example.com","bucket":"b","access_key":"ak","secret_key":"sk"}`)},
		},
	}
	nodes := routeplan.NodeSet{exit.ID: exit, relay.ID: relay}
	users := []auth.UserSpec{{
		UserID: "alice", Enabled: true, EncryptionPassword: "alice-key",
		AllowedExits: []string{fmt.Sprintf("%d", exit.ID)},
	}}

	for _, strategy := range []string{"bond", "flowmux"} {
		route.MultiStrategy = strategy

		client, err := routeplan.MultiSettings(route, nodes, nil, routeplan.Identity{
			UserID: "alice", EncryptionPassword: "alice-key",
		}, nil, false)
		if err != nil {
			t.Fatalf("%s multi client settings: %v", strategy, err)
		}
		if client.UserID != "alice" || client.EncryptionPassword != "alice-key" {
			t.Fatalf("%s multi client identity = %q/%q", strategy, client.UserID, client.EncryptionPassword)
		}

		server, err := routeplan.MultiSettings(route, nodes, nil, routeplan.Identity{}, users, true)
		if err != nil {
			t.Fatalf("%s multi exit settings: %v", strategy, err)
		}
		if server.EncryptionPassword != "route-key" {
			t.Fatalf("%s multi exit fallback key = %q", strategy, server.EncryptionPassword)
		}
		var cfg struct {
			Transports []struct {
				Transport json.RawMessage `json:"transport"`
			} `json:"transports"`
		}
		if err := json.Unmarshal(server.Transport, &cfg); err != nil {
			t.Fatalf("%s decode multi exit transport: %v", strategy, err)
		}
		if len(cfg.Transports) != 2 {
			t.Fatalf("%s subflows = %d", strategy, len(cfg.Transports))
		}
		for i, sub := range cfg.Transports {
			var tr struct {
				Users []struct {
					UserID             string `json:"user_id"`
					EncryptionPassword string `json:"encryption_password"`
				} `json:"users"`
			}
			if err := json.Unmarshal(sub.Transport, &tr); err != nil {
				t.Fatalf("%s decode subflow %d: %v", strategy, i, err)
			}
			if len(tr.Users) != 1 || tr.Users[0].EncryptionPassword != "alice-key" {
				t.Fatalf("%s subflow %d users = %+v", strategy, i, tr.Users)
			}
		}
	}
}
