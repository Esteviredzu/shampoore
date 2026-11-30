package routeplan_test

import (
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
)

func encodeLink(t *testing.T, settings app.Settings) (string, url.Values) {
	t.Helper()
	link, err := app.EncodeURL(&settings)
	if err != nil {
		t.Fatalf("encode link: %v", err)
	}
	parsed, err := url.Parse(link)
	if err != nil {
		t.Fatalf("parse link: %v", err)
	}
	return link, parsed.Query()
}

func TestClientLinksCarryNoTransportPayloadNoise(t *testing.T) {
	exit := panelstore.Node{
		ID: 2, Name: "exit", IsExit: true,
		GeneratedSecrets: map[string]string{"encryption_password": "exit-key"},
	}
	relay := panelstore.Node{
		ID: 1, Name: "relay", IsRelay: true,
		GeneratedSecrets: map[string]string{"encryption_password": "relay-key", "raw_ws_password": "ws-pass"},
	}
	nodes := routeplan.NodeSet{exit.ID: exit, relay.ID: relay}

	t.Run("yandex", func(t *testing.T) {
		hash := "0123456789abcdef0123456789abcdef"
		route := panelstore.Route{
			ID: 31, Name: "board", ExitNodeID: exit.ID, TransportType: "yandex",
			Transport: json.RawMessage(`{"hash":"` + hash + `","board_url":"https://boards.yandex.ru/guest/?hash=` + hash + `",` +
				`"board_queue":65536,"pipe_queue":65536,"send_batch":32,"send_flush_ms":100,` +
				`"delete_batch":512,"delete_flush_ms":2000,"worker_batch":200,"worker_batch_pause_ms":50,` +
				`"worker_scan_sec":5,"worker_threshold_sec":30,"multiuser":true,"users":[{"user_id":"route-31","encryption_password":"service-key"}]}`),
			UserID: "route-31", Enabled: true,
		}
		sf := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport}
		settings, err := routeplan.ClientSettings(route, sf, nodes, routeplan.Identity{UserID: "route-31", EncryptionPassword: "service-key"})
		if err != nil {
			t.Fatalf("client settings: %v", err)
		}
		_, q := encodeLink(t, settings)
		if got := q.Get("t64"); got != "" {
			t.Fatalf("yandex link has t64 noise: %s", got)
		}
		if q.Get("hash") != hash || q.Get("user_id") != "route-31" || q.Get("pw") != "service-key" {
			t.Fatalf("yandex query = %v", q)
		}
	})

	t.Run("telemost", func(t *testing.T) {
		route := panelstore.Route{
			ID: 32, Name: "meeting", ExitNodeID: exit.ID, TransportType: "yandex_telemost_raw",
			Transport: json.RawMessage(`{"conference_link":"https://telemost.yandex.ru/j/abc123?tracking=1","multiuser":true,` +
				`"users":[{"user_id":"route-32","encryption_password":"service-key"}],"app_version":"213.7.0","sdk_version":"5.28.0","role":"SPEAKER"}`),
			UserID: "route-32", Enabled: true,
		}
		sf := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport}
		settings, err := routeplan.ClientSettings(route, sf, nodes, routeplan.Identity{UserID: "route-32", EncryptionPassword: "service-key"})
		if err != nil {
			t.Fatalf("client settings: %v", err)
		}
		_, q := encodeLink(t, settings)
		if got := q.Get("t64"); got != "" {
			t.Fatalf("telemost link has t64 noise: %s", got)
		}
		if q.Get("conference_link") != "abc123" {
			t.Fatalf("telemost conference = %q", q.Get("conference_link"))
		}
	})

	t.Run("telemost_squares", func(t *testing.T) {
		route := panelstore.Route{
			ID: 33, Name: "meeting-squares", ExitNodeID: exit.ID, TransportType: "yandex_telemost_squares",
			Transport: json.RawMessage(`{"conference_link":"https://telemost.yandex.ru/j/def456","multiuser":true,` +
				`"users":[{"user_id":"route-33","encryption_password":"service-key"}],"app_version":"213.7.0","sdk_version":"5.28.0"}`),
			UserID: "route-33", Enabled: true,
		}
		sf := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport}
		settings, err := routeplan.ClientSettings(route, sf, nodes, routeplan.Identity{UserID: "alice", EncryptionPassword: "alice-key"})
		if err != nil {
			t.Fatalf("client settings: %v", err)
		}
		if settings.UserID != "alice" || settings.EncryptionPassword != "alice-key" {
			t.Fatalf("settings identity = %q/%q", settings.UserID, settings.EncryptionPassword)
		}
		_, q := encodeLink(t, settings)
		if got := q.Get("t64"); got != "" {
			t.Fatalf("telemost squares link has t64 noise: %s", got)
		}
		if q.Get("namespace") != "route-33" {
			t.Fatalf("telemost squares namespace = %q", q.Get("namespace"))
		}
		if q.Get("user_id") != "alice" || q.Get("pw") != "alice-key" {
			t.Fatalf("telemost squares identity = %v", q)
		}
	})

	t.Run("raw_ws", func(t *testing.T) {
		route := panelstore.Route{
			ID: 33, Name: "ws", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "raw_ws",
			Transport: json.RawMessage(`{"server_url":"wss://ws.example.com","room":"tunnel-1","password":"ws-pass","raw_ws_password":"ws-pass",` +
				`"decoy_repo_url":"https://github.com/o/r","shape":{"batch":{"window_ms":5}},"multiuser":true,` +
				`"users":[{"user_id":"route-33","encryption_password":"service-key"}]}`),
			UserID: "route-33", Enabled: true,
		}
		sf := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport, RelayNodeID: relay.ID}
		settings, err := routeplan.ClientSettings(route, sf, nodes, routeplan.Identity{UserID: "route-33", EncryptionPassword: "service-key"})
		if err != nil {
			t.Fatalf("client settings: %v", err)
		}
		_, q := encodeLink(t, settings)
		if got := q.Get("t64"); got != "" {
			t.Fatalf("raw_ws link has t64 noise: %s", got)
		}
		if q.Get("room") != "tunnel-1" || q.Get("password") != "ws-pass" || q.Get("server_url") != "wss://ws.example.com" {
			t.Fatalf("raw_ws query = %v", q)
		}
	})

	t.Run("jellyfin", func(t *testing.T) {
		route := panelstore.Route{
			ID: 34, Name: "media", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "jellyfin",
			Transport: json.RawMessage(`{"url":"https://media.example.com","secret":"jf-secret","upstream_url":"http://jellyfin:8096",` +
				`"listen":"127.0.0.1:8096","multiuser":true,"users":[{"user_id":"route-34","encryption_password":"service-key"}]}`),
			UserID: "route-34", Enabled: true,
		}
		sf := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport, RelayNodeID: relay.ID}
		settings, err := routeplan.ClientSettings(route, sf, nodes, routeplan.Identity{UserID: "route-34", EncryptionPassword: "service-key"})
		if err != nil {
			t.Fatalf("client settings: %v", err)
		}
		_, q := encodeLink(t, settings)
		if got := q.Get("t64"); got != "" {
			t.Fatalf("jellyfin link has t64 noise: %s", got)
		}
	})

	t.Run("silo", func(t *testing.T) {
		route := panelstore.Route{
			ID: 38, Name: "s3", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "silo",
			Transport: json.RawMessage(`{"endpoint":"s3.example.com","bucket":"bucket","access_key":"ak","secret_key":"sk",` +
				`"min_file_size_kb":256,"max_file_size_kb":512,"flush_ms":50,"poll_interval_ms":10,"multiuser":true,` +
				`"users":[{"user_id":"route-38","encryption_password":"service-key"}]}`),
			UserID: "route-38", Enabled: true,
		}
		sf := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport, RelayNodeID: relay.ID}
		settings, err := routeplan.ClientSettings(route, sf, nodes, routeplan.Identity{UserID: "route-38", EncryptionPassword: "service-key"})
		if err != nil {
			t.Fatalf("client settings: %v", err)
		}
		_, q := encodeLink(t, settings)
		if got := q.Get("t64"); got != "" {
			t.Fatalf("silo link has t64 noise: %s", got)
		}
	})

	t.Run("livekit", func(t *testing.T) {
		route := panelstore.Route{
			ID: 39, Name: "lk", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "livekit_datachannel",
			Transport: json.RawMessage(`{"signal_url":"https://lk.example.com","api_key":"ak","api_secret":"as",` +
				`"room_prefix":"route-39","data_topic":"shampoore","multiuser":true,` +
				`"users":[{"user_id":"route-39","encryption_password":"service-key"}]}`),
			UserID: "route-39", Enabled: true,
		}
		sf := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport, RelayNodeID: relay.ID}
		settings, err := routeplan.ClientSettings(route, sf, nodes, routeplan.Identity{UserID: "route-39", EncryptionPassword: "service-key"})
		if err != nil {
			t.Fatalf("client settings: %v", err)
		}
		_, q := encodeLink(t, settings)
		if got := q.Get("t64"); got != "" {
			t.Fatalf("livekit link has t64 noise: %s", got)
		}
	})

	t.Run("multi", func(t *testing.T) {
		child := func(id int64, raw string) panelstore.Route {
			return panelstore.Route{ID: id, Name: "raw_ws", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
				TransportType: "raw_ws", Transport: json.RawMessage(raw), Enabled: true}
		}
		first := child(35, `{"server_url":"wss://a.example.com","room":"a","password":"ws-pass","raw_ws_password":"ws-pass"}`)
		second := child(36, `{"server_url":"wss://b.example.com","room":"b","password":"ws-pass","raw_ws_password":"ws-pass"}`)
		multi := panelstore.Route{
			ID: 37, Name: "bond", ExitNodeID: exit.ID, TransportType: "multi", MultiStrategy: "bond",
			SubRouteIDs: []int64{first.ID, second.ID}, UserID: "route-37", Enabled: true,
		}
		routesByID := map[int64]panelstore.Route{first.ID: first, second.ID: second, multi.ID: multi}
		settings, err := routeplan.MultiSettings(multi, nodes, routesByID,
			routeplan.Identity{UserID: "route-37", EncryptionPassword: "service-key"}, nil, false)
		if err != nil {
			t.Fatalf("multi settings: %v", err)
		}
		_, q := encodeLink(t, settings)
		if got := q.Get("t64"); got != "" {
			t.Fatalf("multi link has duplicate t64 payload: %s", got)
		}
		if !strings.Contains(q.Get("t0.type"), "raw_ws") || !strings.Contains(q.Get("t1.type"), "raw_ws") {
			t.Fatalf("multi subflows missing from query: %v", q)
		}
	})
}
