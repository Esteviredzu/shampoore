package yandex_telemost_squares

import (
	"encoding/json"
	"net/url"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/provider/telemost"
)

func rawRouteParams(raw string) app.RouteParams {
	return app.RouteParams{
		Role:               app.RouteRoleExit,
		RouteID:            41,
		RouteName:          "telemost-squares",
		ExitNodeID:         "2",
		EncryptionPassword: "inbound-key",
		Transport:          json.RawMessage(raw),
	}
}

func TestNormalizeConferenceLinkOnSave(t *testing.T) {
	out, err := normalizeRouteTransport(json.RawMessage(`{"conference_link":"https://telemost.yandex.ru/j/abc123?tracking=1","utls_profile":"chrome"}`))
	if err != nil {
		t.Fatal(err)
	}
	var cfg map[string]any
	if err := json.Unmarshal(out, &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg["conference_link"] != "https://telemost.yandex.ru/j/abc123" {
		t.Fatalf("conference_link = %v", cfg["conference_link"])
	}
}

func TestClientPayloadDropsServerTuning(t *testing.T) {
	payload, err := clientTransport(json.RawMessage(`{
		"conference_link":"https://telemost.yandex.ru/j/abc123",
		"utls_profile":"chrome",
		"app_version":"213.7.0",
		"sdk_version":"5.28.0",
		"role":"SPEAKER",
		"multiuser":true,
		"users":[{"user_id":"route-42","encryption_password":"service-key"}]
	}`))
	if err != nil {
		t.Fatal(err)
	}
	var cfg map[string]any
	if err := json.Unmarshal(payload, &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg["conference_link"] != "https://telemost.yandex.ru/j/abc123" || cfg["utls_profile"] != "chrome" {
		t.Fatalf("client payload = %v", cfg)
	}
	for _, key := range []string{"app_version", "sdk_version", "role", "multiuser", "users"} {
		if _, ok := cfg[key]; ok {
			t.Fatalf("server tuning %q leaked into the client payload: %v", key, cfg)
		}
	}
}

func TestExitConfigIsMultiuserAndKeepsConference(t *testing.T) {
	settings, err := routeConfig(rawRouteParams(`{"conference_link":"https://telemost.yandex.ru/j/abc123"}`), true)
	if err != nil {
		t.Fatalf("route config: %v", err)
	}
	var cfg map[string]any
	if err := json.Unmarshal(settings.Transport, &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg["multiuser"] != true {
		t.Fatalf("exit config is not multiuser: %v", cfg)
	}
	if users, _ := cfg["users"].([]any); len(users) != 0 {
		t.Fatalf("exit config embeds stale users: %v", cfg["users"])
	}
	if got := telemost.ConferenceKey(settings.Transport); got != "abc123" {
		t.Fatalf("conference key = %q", got)
	}
}

func TestRouteConfigCarriesNamespace(t *testing.T) {
	params := rawRouteParams(`{"conference_link":"https://telemost.yandex.ru/j/abc123"}`)
	settings, err := routeConfig(params, true)
	if err != nil {
		t.Fatalf("exit config: %v", err)
	}
	var server map[string]any
	if err := json.Unmarshal(settings.Transport, &server); err != nil {
		t.Fatal(err)
	}
	if server["namespace"] != "route-41" {
		t.Fatalf("exit namespace = %v, want route-41", server["namespace"])
	}

	client, err := routeConfig(params, false)
	if err != nil {
		t.Fatalf("client config: %v", err)
	}
	client.UserID = "alice"
	client.EncryptionPassword = "alice-key"
	link, err := app.EncodeURL(&client)
	if err != nil {
		t.Fatalf("encode link: %v", err)
	}
	parsed, err := url.Parse(link)
	if err != nil {
		t.Fatal(err)
	}
	q := parsed.Query()
	if q.Get("t64") != "" {
		t.Fatalf("telemost link carries t64: %s", link)
	}
	if q.Get("namespace") != "route-41" {
		t.Fatalf("link namespace = %q", q.Get("namespace"))
	}
	if q.Get("pw") != "alice-key" || q.Get("user_id") != "alice" {
		t.Fatalf("link identity = %v", q)
	}

	multi := params
	multi.RouteID = 60
	multi.SubRouteID = 41
	childSettings, err := routeConfig(multi, true)
	if err != nil {
		t.Fatal(err)
	}
	var child map[string]any
	if err := json.Unmarshal(childSettings.Transport, &child); err != nil {
		t.Fatal(err)
	}
	if child["namespace"] != "route-60-41" {
		t.Fatalf("multi child namespace = %v", child["namespace"])
	}
	if telemost.KCPConv("https://telemost.yandex.ru/j/abc123", "route-41") ==
		telemost.KCPConv("https://telemost.yandex.ru/j/abc123", "route-60-41") {
		t.Fatal("standalone and multi child share one KCP conversation")
	}
}

func TestPasswordResolverTracksRotatedKeys(t *testing.T) {
	registry := auth.NewRegistry()
	if err := registry.Replace([]auth.UserSpec{{UserID: "alice", Enabled: true, EncryptionPassword: "old-key"}}); err != nil {
		t.Fatal(err)
	}
	resolver := auth.NewRegistryPasswordResolver(registry, "fallback")
	if key, err := resolver("alice"); err != nil || key != "old-key" {
		t.Fatalf("initial key = %q, %v", key, err)
	}
	if err := registry.Replace([]auth.UserSpec{{UserID: "alice", Enabled: true, EncryptionPassword: "new-key"}}); err != nil {
		t.Fatal(err)
	}
	if key, err := resolver("alice"); err != nil || key != "new-key" {
		t.Fatalf("rotated key = %q, %v", key, err)
	}
	if _, err := resolver("bob"); err == nil {
		t.Fatal("unknown user was accepted")
	}
}
