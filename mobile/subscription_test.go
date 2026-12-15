package mobile

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
)

const subscriptionFixture = `[
  {
    "name": "raw-relay",
    "type": "raw_ws",
    "user_id": "alice",
    "exit_node_id": "2",
    "encryption_password": "alice-key",
    "transport": {
      "server_url": "wss://ws.example.com",
      "room": "tunnel-1",
      "password": "room-pass",
      "raw_ws_password": "room-pass"
    }
  }
]`

func TestConfigLinksKeepIdentityAndTransportFields(t *testing.T) {
	links, err := ConfigLinks(subscriptionFixture)
	if err != nil {
		t.Fatalf("ConfigLinks: %v", err)
	}
	if strings.Count(links, "shampoore://") != 1 {
		t.Fatalf("links = %q", links)
	}
	if !app.IsBundle(links) {
		t.Fatalf("ConfigLinks produced a legacy link, want a compressed bundle: %q", links)
	}
	parsed, err := app.ParseSource(links)
	if err != nil {
		t.Fatalf("parse generated link: %v", err)
	}
	if parsed.UserID != "alice" || parsed.EncryptionPassword != "alice-key" || parsed.ExitNodeID != "2" {
		t.Fatalf("identity = %q/%q/%q", parsed.UserID, parsed.EncryptionPassword, parsed.ExitNodeID)
	}
	var transport map[string]any
	if err := json.Unmarshal(parsed.Transport, &transport); err != nil {
		t.Fatalf("transport: %v", err)
	}
	if transport["room"] != "tunnel-1" || transport["server_url"] != "wss://ws.example.com" {
		t.Fatalf("transport = %v", transport)
	}
}

func TestConfigLinksRejectIdentityWithoutKey(t *testing.T) {
	payload := strings.Replace(subscriptionFixture, `"encryption_password": "alice-key",`, "", 1)
	if _, err := ConfigLinks(payload); err == nil || !strings.Contains(err.Error(), "encryption_password") {
		t.Fatalf("ConfigLinks without key err = %v", err)
	}
}

func TestStartClientFromSubscriptionRejectsIndex(t *testing.T) {
	resetMobileState(t)
	got := StartClientFromSubscription(subscriptionFixture, 3)
	if !strings.Contains(got, "out of range") {
		t.Fatalf("StartClientFromSubscription err = %q", got)
	}
}

func TestConfigLinksCarryReadableRouteNames(t *testing.T) {
	payload := `[
	  {"name":"Home WS","type":"raw_ws","user_id":"alice","exit_node_id":"2",
	   "encryption_password":"k",
	   "transport":{"server_url":"wss://ws.example.com","room":"tunnel-1","password":"p"}},
	  {"name":"Bond fast","type":"raw_ws","user_id":"alice","exit_node_id":"2",
	   "encryption_password":"k",
	   "transport":{"server_url":"wss://ws2.example.com","room":"tunnel-2","password":"p"}}
	]`
	links, err := ConfigLinks(payload)
	if err != nil {
		t.Fatalf("ConfigLinks: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(links), "\n")
	if len(lines) != 2 {
		t.Fatalf("links = %d, want 2: %q", len(lines), links)
	}
	for i, want := range []string{"Home WS", "Bond fast"} {
		line := strings.TrimSpace(lines[i])
		if !strings.HasSuffix(line, "#"+strings.ReplaceAll(want, " ", "%20")) {
			t.Fatalf("link %d = %q, want the %q name after #", i, line, want)
		}

		settings, err := app.ParseSource(line)
		if err != nil {
			t.Fatalf("parse link %d: %v", i, err)
		}
		if settings.Name != want {
			t.Fatalf("link %d decodes to name %q, want %q", i, settings.Name, want)
		}
	}
}

func TestConfigLinksWithoutNamesStayParseable(t *testing.T) {
	payload := `[{"type":"raw_ws","user_id":"alice","exit_node_id":"2",
	  "encryption_password":"k",
	  "transport":{"server_url":"wss://ws.example.com","room":"r","password":"p"}}]`
	links, err := ConfigLinks(payload)
	if err != nil {
		t.Fatalf("ConfigLinks: %v", err)
	}
	if strings.Contains(links, "#") {
		t.Fatalf("link = %q, want no fragment for an unnamed route", links)
	}
	if _, err := app.ParseSource(links); err != nil {
		t.Fatalf("parse link: %v", err)
	}
}
