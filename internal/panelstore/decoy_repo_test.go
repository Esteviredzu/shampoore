package panelstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestNormalizeDecoyRepoURL(t *testing.T) {
	valid := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"https://github.com/Esteviredzu/example_website", "https://github.com/Esteviredzu/example_website"},
		{"https://github.com/owner/repo/", "https://github.com/owner/repo"},
		{"https://www.github.com/owner/repo", "https://github.com/owner/repo"},
		{"https://codeload.github.com/owner/repo/zip/refs/heads/main.zip", "https://codeload.github.com/owner/repo/zip/refs/heads/main.zip"},
	}
	for _, tc := range valid {
		got, err := normalizeDecoyRepoURL(TransportSWS, tc.in, DescriptorPolicy{})
		if err != nil {
			t.Fatalf("normalizeDecoyRepoURL(%q) error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("normalizeDecoyRepoURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	invalid := []string{
		"http://github.com/owner/repo",
		"https://gitlab.com/owner/repo",
		"https://github.com/owner",
		"https://github.com/owner/repo/extra",
		"https://github.com/owner/repo?ref=dev",
		"https://github.com/owner/repo#readme",
		"https://user:pass@github.com/owner/repo",
		"https://github.com/ow ner/repo",
		"ftp://github.com/owner/repo",
	}
	for _, raw := range invalid {
		if got, err := normalizeDecoyRepoURL(TransportSWS, raw, DescriptorPolicy{}); err == nil {
			t.Fatalf("normalizeDecoyRepoURL(%q) = %q, want error", raw, got)
		}
	}

	if _, err := normalizeDecoyRepoURL(TransportSilo, "https://github.com/owner/repo", DescriptorPolicy{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("silo decoy url error = %v, want ErrInvalid", err)
	}

	if got, err := normalizeDecoyRepoURL(TransportLiveKit, "https://github.com/owner/repo", DescriptorPolicy{}); err != nil {
		t.Fatalf("livekit decoy url error = %v", err)
	} else if got != "https://github.com/owner/repo" {
		t.Fatalf("livekit decoy url = %q", got)
	}
}

func TestRouteDecoyRepoURLRoundTrip(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	relay := mkRelay(t, store, "relay-decoy", "ws.example.com")
	exit := mkExit(t, store, "exit-decoy")
	route, err := store.CreateRoute(ctx, Route{
		Name:          "decoy-route",
		RelayNodeID:   relay.ID,
		ExitNodeID:    exit.ID,
		TransportType: TransportSWS,
		Transport:     []byte(`{"server_url":"wss://ws.example.com","room":"r1","decoy_repo_url":"https://github.com/owner/repo/"}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create route: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(route.Transport, &obj); err != nil {
		t.Fatal(err)
	}
	if obj["decoy_repo_url"] != "https://github.com/owner/repo" {
		t.Fatalf("stored decoy url = %v", obj["decoy_repo_url"])
	}
	if obj["sws_password"] == nil || obj["password"] == nil {
		t.Fatalf("route secrets were not generated: %s", route.Transport)
	}
}

func TestRouteRejectsInvalidDecoyRepoURL(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	relay := mkRelay(t, store, "relay-bad-decoy", "ws.example.com")
	exit := mkExit(t, store, "exit-bad-decoy")
	_, err := store.CreateRoute(ctx, Route{
		Name:          "bad-decoy",
		RelayNodeID:   relay.ID,
		ExitNodeID:    exit.ID,
		TransportType: TransportSWS,
		Transport:     []byte(`{"server_url":"wss://ws.example.com","room":"r1","decoy_repo_url":"http://github.com/owner/repo"}`),
		Enabled:       true,
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("create error = %v, want ErrInvalid", err)
	}
}
