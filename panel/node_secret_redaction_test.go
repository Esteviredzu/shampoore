package panel

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestNodeAPIHidesSSHCredentials(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx := context.Background()
	node, err := store.CreateNode(ctx, panelstore.Node{
		Name:          "secret-node",
		SSHHost:       "203.0.113.50",
		SSHUser:       "root",
		SSHPrivateKey: "-----BEGIN OPENSSH PRIVATE KEY-----\nsecret-key\n-----END OPENSSH PRIVATE KEY-----",
		SSHPassword:   "secret-password",
		IsRelay:       true,
	})
	if err != nil {
		t.Fatal(err)
	}

	rec := perform(api.Handler(), http.MethodGet, "/api/nodes", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/nodes = %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, forbidden := range []string{"secret-key", "secret-password", node.NodeSecret, `"ssh_private_key"`, `"ssh_password"`, `"node_secret"`} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("GET /api/nodes leaks %q: %s", forbidden, body)
		}
	}
	if !strings.Contains(body, `"ssh_auth_mode":"key"`) {
		t.Fatalf("GET /api/nodes lost auth mode: %s", body)
	}

	updateBody := `{"name":"secret-node-2","ssh_host":"203.0.113.50","ssh_user":"root","is_relay":true}`
	rec = perform(api.Handler(), http.MethodPut, "/api/nodes/"+itoa(node.ID), updateBody, authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT /api/nodes = %d: %s", rec.Code, rec.Body.String())
	}
	stored, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.SSHPrivateKey != node.SSHPrivateKey || stored.SSHPassword != node.SSHPassword {
		t.Fatalf("update without credentials dropped them: %+v", stored)
	}
	if strings.Contains(rec.Body.String(), "secret-key") || strings.Contains(rec.Body.String(), "secret-password") {
		t.Fatalf("PUT response leaks credentials: %s", rec.Body.String())
	}
}
