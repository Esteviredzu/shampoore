package apppolicy_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/panelstore/apppolicy"

	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
)

func newPolicyStore(t *testing.T) *panelstore.Store {
	t.Helper()
	store, err := panelstore.Open(context.Background(), ":memory:", panelstore.WithTransportPolicy(apppolicy.Policy{}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func rawWSRoute(domain string) []byte {
	return []byte(`{"server_url":"wss://` + domain + `","room":"room-1"}`)
}

func policyNodes(t *testing.T, store *panelstore.Store) (panelstore.Node, panelstore.Node) {
	t.Helper()
	ctx := context.Background()
	relay, err := store.CreateNode(ctx, panelstore.Node{
		Name: "relay", SSHHost: "203.0.113.1", IsRelay: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	exit, err := store.CreateNode(ctx, panelstore.Node{Name: "exit", SSHHost: "198.51.100.1", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	return relay, exit
}

func TestPolicyStrictRelayBinding(t *testing.T) {
	store := newPolicyStore(t)
	ctx := context.Background()
	relay, exit := policyNodes(t, store)

	if _, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "raw-no-relay", ExitNodeID: exit.ID, TransportType: "raw_ws", Enabled: true,
	}); !errors.Is(err, panelstore.ErrInvalid) {
		t.Fatalf("raw_ws without relay error = %v, want invalid", err)
	}
	if _, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "raw-ok", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "raw_ws",
		Transport: rawWSRoute("ws.example.com"), Enabled: true,
	}); err != nil {
		t.Fatalf("raw_ws with relay: %v", err)
	}
	if _, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "yandex-with-relay", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "yandex",
		Transport: []byte(`{"hash":"0123456789abcdef0123456789abcdef"}`), Enabled: true,
	}); !errors.Is(err, panelstore.ErrInvalid) {
		t.Fatalf("yandex with relay error = %v, want invalid", err)
	}
	yandex, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "yandex-direct", ExitNodeID: exit.ID, TransportType: "yandex",
		Transport: []byte(`{"hash":"0123456789abcdef0123456789abcdef"}`), Enabled: true,
	})
	if err != nil {
		t.Fatalf("yandex without relay: %v", err)
	}
	if yandex.UserID != "" {
		t.Fatalf("route service user = %q, want empty", yandex.UserID)
	}
	if _, err := store.GetUser(ctx, "route-"+itoa(yandex.ID)); !errors.Is(err, panelstore.ErrNotFound) {
		t.Fatalf("service user should not exist: %v", err)
	}
	if err := store.DeleteRoute(ctx, yandex.ID); err != nil {
		t.Fatal(err)
	}
}

func TestDeletingRelayRemovesMultiStandaloneRoute(t *testing.T) {
	store := newPolicyStore(t)
	ctx := context.Background()
	relay, exit := policyNodes(t, store)
	multi, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "multi-relay-delete", ExitNodeID: exit.ID, TransportType: "multi",
		MultiStrategy: "bond", Enabled: true,
		Transports: []panelstore.RouteSubflow{
			{Type: "raw_ws", RelayNodeID: relay.ID, Transport: rawWSRoute("ws.example.com")},
			{Type: "yandex", Transport: []byte(`{"hash":"0123456789abcdef0123456789abcdef"}`)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteNode(ctx, relay.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetRoute(ctx, multi.ID); !errors.Is(err, panelstore.ErrNotFound) {
		t.Fatalf("multi route survived relay deletion: %v", err)
	}
}

func itoa(v int64) string {
	return fmt.Sprintf("%d", v)
}

func TestPolicyExposesJellyfinPairBroker(t *testing.T) {
	policy := apppolicy.Policy{}
	if !policy.Known("jellyfin") {
		t.Fatal("policy does not know jellyfin")
	}
	if policy.IsMulti("jellyfin") {
		t.Fatal("jellyfin must not be a multi composer")
	}
	if policy.AllowsDecoy("jellyfin") {
		t.Fatal("jellyfin is its own decoy")
	}

	found := false
	for _, spec := range policy.Secrets() {
		if spec.Key == "jellyfin_secret" {
			found = true
			if !spec.Editable {
				t.Fatal("jellyfin_secret must be editable")
			}
			if spec.Generator.Kind != "hex" || spec.Generator.Bytes != 32 {
				t.Fatalf("jellyfin_secret generator = %+v", spec.Generator)
			}
		}
	}
	if !found {
		t.Fatal("policy secrets do not include jellyfin_secret")
	}

	descriptor, ok := app.DescriptorFor("jellyfin")
	if !ok {
		t.Fatal("jellyfin descriptor is not registered")
	}
	if got := descriptor.RelayUpstreamAddr(); got != "jellyfin-broker:8097" {
		t.Fatalf("relay upstream = %q", got)
	}
	if descriptor.Caps.Relay == nil {
		t.Fatal("jellyfin relay capability is missing")
	}
	for _, key := range descriptor.Caps.Relay.RelaySecrets() {
		if key == "encryption_password" {
			t.Fatal("relay must not require the encryption password")
		}
	}
}
