package panelstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func transportDomain(t *testing.T, raw []byte, field string) string {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("decode transport: %v", err)
	}
	value, _ := obj[field].(string)
	return value
}

func TestPrepareRouteTransportNormalizesBareDomain(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	relay := mkRelay(t, store, "relay-domain", "")
	exit := mkExit(t, store, "exit-domain")

	rawWS, err := store.CreateRoute(ctx, Route{
		Name:          "bare-raw-ws",
		RelayNodeID:   relay.ID,
		ExitNodeID:    exit.ID,
		TransportType: TransportRawWS,
		Transport:     []byte(`{"server_url":"call2.kakaobaobab.casa","room":"room-1"}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create raw_ws route: %v", err)
	}
	if got := transportDomain(t, rawWS.Transport, "server_url"); got != "wss://call2.kakaobaobab.casa" {
		t.Fatalf("raw_ws server_url = %q", got)
	}

	exit2 := mkExit(t, store, "exit-domain-2")
	jellyfin, err := store.CreateRoute(ctx, Route{
		Name:          "bare-jellyfin",
		RelayNodeID:   relay.ID,
		ExitNodeID:    exit2.ID,
		TransportType: "jellyfin",
		Transport:     []byte(`{"url":"://example.com","secret":"jelly","mode":"pair"}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create jellyfin route: %v", err)
	}
	if got := transportDomain(t, jellyfin.Transport, "url"); got != "https://example.com" {
		t.Fatalf("jellyfin url = %q", got)
	}

	exit3 := mkExit(t, store, "exit-domain-3")
	silo, err := store.CreateRoute(ctx, Route{
		Name:          "bare-silo",
		RelayNodeID:   relay.ID,
		ExitNodeID:    exit3.ID,
		TransportType: TransportSilo,
		Transport:     []byte(`{"endpoint":"s3.example.com"}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create silo route: %v", err)
	}
	if got := transportDomain(t, silo.Transport, "endpoint"); got != "https://s3.example.com" {
		t.Fatalf("silo endpoint = %q", got)
	}
}

func TestBareAndSchemedDomainConflictOnSameRelay(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	relay := mkRelay(t, store, "relay-domain-conflict", "")
	exitA := mkExit(t, store, "exit-conflict-a")
	exitB := mkExit(t, store, "exit-conflict-b")

	if _, err := store.CreateRoute(ctx, Route{
		Name:          "bare-domain",
		RelayNodeID:   relay.ID,
		ExitNodeID:    exitA.ID,
		TransportType: TransportRawWS,
		Transport:     []byte(`{"server_url":"call2.kakaobaobab.casa","room":"room-a"}`),
		Enabled:       true,
	}); err != nil {
		t.Fatalf("create bare domain route: %v", err)
	}
	_, err := store.CreateRoute(ctx, Route{
		Name:          "schemed-domain",
		RelayNodeID:   relay.ID,
		ExitNodeID:    exitB.ID,
		TransportType: TransportRawWS,
		Transport:     []byte(`{"server_url":"wss://call2.kakaobaobab.casa","room":"room-b"}`),
		Enabled:       true,
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate domain error = %v, want conflict", err)
	}
}

func TestUserEncryptionPasswordsAreGeneratedAndRotated(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	user, err := store.CreateUser(ctx, User{Name: "Alice", Enabled: true})
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	if len(user.EncryptionPassword) != 64 {
		t.Fatalf("user key length = %d, want 64 hex chars", len(user.EncryptionPassword))
	}

	relay := mkRelay(t, store, "relay-user-key", "")
	exit := mkExit(t, store, "exit-user-key")
	route, err := store.CreateRoute(ctx, Route{
		Name:          "user-key-route",
		RelayNodeID:   relay.ID,
		ExitNodeID:    exit.ID,
		TransportType: TransportRawWS,
		Transport:     rawWSTransport("user-key.example.com"),
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create route: %v", err)
	}
	if route.UserID != "" {
		t.Fatalf("route still has a service identity: %q", route.UserID)
	}

	rotated, err := store.RotateUserEncryptionPassword(ctx, user.ID)
	if err != nil {
		t.Fatalf("rotate key: %v", err)
	}
	if rotated.EncryptionPassword == "" || rotated.EncryptionPassword == user.EncryptionPassword {
		t.Fatalf("key was not rotated: %q -> %q", user.EncryptionPassword, rotated.EncryptionPassword)
	}
	node, err := store.GetNode(ctx, exit.ID)
	if err != nil {
		t.Fatalf("get exit: %v", err)
	}
	if !node.NeedsDeploy {
		t.Fatal("exit node was not marked for deployment after key rotation")
	}
}

func TestEnsureUserSecretsBackfillsLegacyUsers(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	user, err := store.CreateUser(ctx, User{Name: "Legacy", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE users SET encryption_password = '' WHERE id = ?`, user.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.ensureUserSecrets(ctx); err != nil {
		t.Fatalf("ensure user secrets: %v", err)
	}
	reloaded, err := store.GetUser(ctx, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(reloaded.EncryptionPassword) != 64 {
		t.Fatalf("backfilled key = %q", reloaded.EncryptionPassword)
	}
}
