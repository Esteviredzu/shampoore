package panel

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestSweepNodeHealthMarksStaleNodeOffline(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx := context.Background()
	node, err := store.CreateNode(ctx, panelstore.Node{
		Name:    "offline-node",
		SSHHost: "203.0.113.77",
		SSHPort: 22,
		IsRelay: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RecordNodeMetrics(ctx, node.ID, panelstore.NodeMetrics{}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}

	api.nodeOnlineWindow = time.Nanosecond
	api.nodeProbe = func(context.Context, panelstore.Node) error {
		return errors.New("dial tcp 203.0.113.77:22: connection refused")
	}
	time.Sleep(2 * time.Millisecond)
	api.sweepNodeHealth(ctx)

	stored, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != panelstore.NodeStatusOffline {
		t.Fatalf("status = %q, want %q", stored.Status, panelstore.NodeStatusOffline)
	}
	if !strings.Contains(stored.LastError, "no agent heartbeat") {
		t.Fatalf("last_error = %q, want a heartbeat reason", stored.LastError)
	}
	if !strings.Contains(stored.LastError, "connection refused") {
		t.Fatalf("last_error = %q, want the probe failure", stored.LastError)
	}
	if stored.LastSeen.IsZero() {
		t.Fatal("last_seen must be preserved so the UI can show the last response time")
	}

	rec := perform(api.Handler(), http.MethodGet, "/api/nodes", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/nodes = %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"status":"offline"`) || !strings.Contains(body, `"online":false`) {
		t.Fatalf("offline node is not reported as offline: %s", body)
	}
}

func TestSweepNodeHealthLeavesFreshNodeOnline(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx := context.Background()
	node, err := store.CreateNode(ctx, panelstore.Node{
		Name:    "fresh-node",
		SSHHost: "203.0.113.78",
		SSHPort: 22,
		IsRelay: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RecordNodeMetrics(ctx, node.ID, panelstore.NodeMetrics{}); err != nil {
		t.Fatal(err)
	}
	probed := false
	api.nodeProbe = func(context.Context, panelstore.Node) error {
		probed = true
		return nil
	}
	api.sweepNodeHealth(ctx)

	stored, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != panelstore.NodeStatusOnline {
		t.Fatalf("fresh node status = %q, want online", stored.Status)
	}
	if !stored.Online {
		t.Fatalf("fresh node must report online: %+v", stored)
	}
	if probed {
		t.Fatal("fresh nodes must not be probed")
	}
}
