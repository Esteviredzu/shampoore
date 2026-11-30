package panelstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestNodeKeepsOnlyEncryptionPasswordInternal(t *testing.T) {
	store := newTestStore(t)
	node := mkRelay(t, store, "relay-secrets", "ws.example.com")
	if strings.TrimSpace(node.GeneratedSecrets["encryption_password"]) == "" {
		t.Fatal("missing encryption_password")
	}
	if len(node.GeneratedSecrets) != 1 {
		t.Fatalf("generated secrets = %+v, want only encryption_password", node.GeneratedSecrets)
	}
	data, err := json.Marshal(node)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"generated_secrets", `"secrets"`, `"transports"`, "encryption_cipher"} {
		if strings.Contains(string(data), forbidden) {
			t.Fatalf("node JSON leaks %s: %s", forbidden, data)
		}
	}
}

func TestNodeRequiresRole(t *testing.T) {
	store := newTestStore(t)
	_, err := store.CreateNode(context.Background(), Node{Name: "roleless", SSHHost: "203.0.113.91"})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("roleless node error = %v, want invalid", err)
	}
}
