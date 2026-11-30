package panelstore

import (
	"context"
	"path/filepath"
	"testing"
)

type testPolicy struct {
	DescriptorPolicy
}

func (testPolicy) Known(kind string) bool {
	return kind == "plugin_transport" || DescriptorPolicy{}.Known(kind)
}

func TestDescriptorPolicyMatchesHistoricalBehaviour(t *testing.T) {
	policy := DescriptorPolicy{}
	for _, kind := range []string{TransportRawWS, TransportSilo, TransportLiveKit, TransportMulti} {
		if !policy.Known(kind) {
			t.Fatalf("DescriptorPolicy does not know %q", kind)
		}
	}
	if policy.Known("plugin_transport") {
		t.Fatal("DescriptorPolicy accepted an unknown transport")
	}
	if !policy.IsMulti(TransportMulti) || policy.IsMulti(TransportRawWS) {
		t.Fatal("DescriptorPolicy multi detection is wrong")
	}
	if len(policy.MultiStrategies(TransportMulti)) != 2 {
		t.Fatalf("DescriptorPolicy strategies = %+v", policy.MultiStrategies(TransportMulti))
	}
	if !policy.AllowsDecoy(TransportRawWS) || policy.AllowsDecoy(TransportSilo) {
		t.Fatal("DescriptorPolicy decoy policy is wrong")
	}
	if !policy.EditableSecret("raw_ws_password") {
		t.Fatal("raw_ws_password should be editable")
	}
	if policy.EditableSecret("tunnel_id") {
		t.Fatal("tunnel_id should not be editable")
	}
}

func TestStoreAcceptsInjectedTransportPolicy(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(context.Background(), filepath.Join(dir, "panel.db"),
		WithTransportPolicy(testPolicy{}))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	node, err := store.CreateNode(context.Background(), Node{
		Name:    "plugin-relay",
		SSHHost: "203.0.113.1",
		IsRelay: true,
	})
	if err != nil {
		t.Fatalf("create node: %v", err)
	}
	if node.GeneratedSecrets["encryption_password"] == "" {
		t.Fatal("encryption_password was not generated")
	}
}
