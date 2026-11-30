package panelstore

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestNodeJSONNeverExposesSecrets(t *testing.T) {
	node := Node{
		ID:            7,
		Name:          "exit-1",
		SSHHost:       "203.0.113.10",
		SSHPort:       22,
		SSHUser:       "root",
		SSHPrivateKey: "-----BEGIN OPENSSH PRIVATE KEY-----\nsecret\n-----END OPENSSH PRIVATE KEY-----",
		SSHPassword:   "super-secret",
		NodeSecret:    "node-secret-token",
		GeneratedSecrets: map[string]string{
			"encryption_password": "route-key",
		},
		IsExit: true,
	}
	data, err := json.Marshal(node)
	if err != nil {
		t.Fatal(err)
	}
	encoded := string(data)
	for _, forbidden := range []string{"secret", "BEGIN OPENSSH", "node_secret", "generated_secrets", "ssh_private_key", "ssh_password"} {
		if strings.Contains(encoded, forbidden) {
			t.Fatalf("marshalled node leaks %q: %s", forbidden, encoded)
		}
	}
	if !strings.Contains(encoded, `"ssh_auth_mode":"key"`) {
		t.Fatalf("marshalled node lost auth mode: %s", encoded)
	}
}

func TestNodeJSONAcceptsWriteOnlySecrets(t *testing.T) {
	var node Node
	raw := `{"name":"relay-1","ssh_host":"203.0.113.11","is_relay":true,
		"ssh_private_key":"key-material","ssh_password":"pw","node_secret":"secret"}`
	if err := json.Unmarshal([]byte(raw), &node); err != nil {
		t.Fatal(err)
	}
	if node.SSHPrivateKey != "key-material" || node.SSHPassword != "pw" || node.NodeSecret != "secret" {
		t.Fatalf("write-only secrets were not decoded: %+v", node)
	}
}

func TestUpdateNodeKeepsCredentialsWhenOmitted(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	created, err := store.CreateNode(ctx, Node{
		Name:          "relay-keep",
		SSHHost:       "203.0.113.12",
		SSHUser:       "root",
		SSHPrivateKey: "keep-key",
		SSHPassword:   "keep-password",
		IsRelay:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	updated, err := store.UpdateNode(ctx, Node{
		ID:      created.ID,
		Name:    "relay-keep-2",
		SSHHost: "203.0.113.12",
		SSHUser: "root",
		IsRelay: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.SSHPrivateKey != "keep-key" || updated.SSHPassword != "keep-password" {
		t.Fatalf("update dropped stored credentials: %+v", updated)
	}

	rotated, err := store.UpdateNode(ctx, Node{
		ID:          created.ID,
		Name:        "relay-keep-2",
		SSHHost:     "203.0.113.12",
		SSHUser:     "root",
		SSHPassword: "new-password",
		IsRelay:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rotated.SSHPrivateKey != "" || rotated.SSHPassword != "new-password" {
		t.Fatalf("explicit credential replacement failed: %+v", rotated)
	}
}
