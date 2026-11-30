package panelstore

import (
	"context"
	"testing"
)

func TestDeployClearsNeedsDeployOnlyForSameRevision(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	node := mkRelay(t, store, "relay-rev", "ws.example.com")
	if !node.NeedsDeploy || node.ConfigRevision != 1 {
		t.Fatalf("new node flags = %+v", node)
	}
	rev := node.ConfigRevision
	if err := store.MarkNodesNeedDeploy(ctx, []int64{node.ID}); err != nil {
		t.Fatal(err)
	}
	flagged, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !flagged.NeedsDeploy || flagged.ConfigRevision != rev+1 {
		t.Fatalf("after marking = %+v", flagged)
	}

	if err := store.RecordNodeDeploy(ctx, node.ID, NodeStatusDeployed, "", rev); err != nil {
		t.Fatal(err)
	}
	stillPending, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !stillPending.NeedsDeploy {
		t.Fatalf("stale deploy cleared needs_deploy: %+v", stillPending)
	}
	if err := store.RecordNodeDeploy(ctx, node.ID, NodeStatusDeployed, "", flagged.ConfigRevision); err != nil {
		t.Fatal(err)
	}
	done, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if done.NeedsDeploy {
		t.Fatalf("current deploy did not clear needs_deploy: %+v", done)
	}
}

func TestRouteCRUDMarksAffectedNodesNeedsDeploy(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	relay := mkRelay(t, store, "relay-flags", "ws.example.com")
	exit := mkExit(t, store, "exit-flags")
	clear := func() {
		t.Helper()
		for _, id := range []int64{relay.ID, exit.ID} {
			node, err := store.GetNode(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.RecordNodeDeploy(ctx, id, NodeStatusDeployed, "", node.ConfigRevision); err != nil {
				t.Fatal(err)
			}
		}
	}
	clear()
	route, err := store.CreateRoute(ctx, Route{
		Name: "flags-route", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportRawWS, Transport: rawWSTransport("ws.example.com"), Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{relay.ID, exit.ID} {
		node, _ := store.GetNode(ctx, id)
		if !node.NeedsDeploy {
			t.Fatalf("create route did not flag node %d", id)
		}
	}
	clear()
	route.Enabled = false
	if _, err := store.UpdateRoute(ctx, route); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{relay.ID, exit.ID} {
		node, _ := store.GetNode(ctx, id)
		if !node.NeedsDeploy {
			t.Fatalf("disable route did not flag node %d", id)
		}
	}
	clear()
	if err := store.DeleteRoute(ctx, route.ID); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{relay.ID, exit.ID} {
		node, _ := store.GetNode(ctx, id)
		if !node.NeedsDeploy {
			t.Fatalf("delete route did not flag node %d", id)
		}
	}
}
