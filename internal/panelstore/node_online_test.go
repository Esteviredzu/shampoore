package panelstore

import (
	"context"
	"testing"
	"time"
)

func TestNodeOnlineFollowsHeartbeatFreshness(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	node := mkRelay(t, store, "relay-online", "ws.online.example.com")

	if err := store.RecordNodeMetrics(ctx, node.ID, NodeMetrics{}); err != nil {
		t.Fatalf("record heartbeat: %v", err)
	}
	fresh, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !fresh.Online {
		t.Fatalf("fresh heartbeat must report online: %+v", fresh)
	}
	if fresh.Status != NodeStatusOnline {
		t.Fatalf("status after heartbeat = %q", fresh.Status)
	}

	staleAt := time.Now().Add(-2 * NodeOnlineWindow)
	if _, err := store.db.ExecContext(ctx,
		`UPDATE nodes SET last_seen = ? WHERE id = ?`, formatTime(staleAt), node.ID); err != nil {
		t.Fatalf("age last_seen: %v", err)
	}
	stale, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stale.Online {
		t.Fatalf("stale heartbeat must report offline: %+v", stale)
	}
	if stale.LastSeen.IsZero() {
		t.Fatal("last_seen must be preserved for the UI")
	}

	listed, err := store.ListNode(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].Online {
		t.Fatalf("ListNodes must compute online from last_seen: %+v", listed)
	}
}

func TestNodeIsOnlineWindowBoundary(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name   string
		seen   time.Time
		online bool
	}{
		{name: "never", seen: time.Time{}, online: false},
		{name: "fresh", seen: now.Add(-NodeOnlineWindow + time.Second), online: true},
		{name: "expired", seen: now.Add(-NodeOnlineWindow - time.Second), online: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := (Node{LastSeen: tc.seen}).IsOnline(now); got != tc.online {
				t.Fatalf("IsOnline(%v) = %v, want %v", tc.seen, got, tc.online)
			}
		})
	}
}

func TestMarkNodeOfflineIfStaleIgnoresFresherHeartbeat(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	node := mkRelay(t, store, "relay-race", "ws.race.example.com")
	if err := store.RecordNodeMetrics(ctx, node.ID, NodeMetrics{}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(2 * time.Millisecond)
	if err := store.RecordNodeMetrics(ctx, node.ID, NodeMetrics{}); err != nil {
		t.Fatal(err)
	}
	marked, err := store.MarkNodeOfflineIfStale(ctx, node.ID, snapshot.LastSeen, "stale snapshot")
	if err != nil {
		t.Fatal(err)
	}
	if marked {
		t.Fatal("a heartbeat that arrived during the probe must win over the stale snapshot")
	}
	latest, err := store.GetNode(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if latest.Status != NodeStatusOnline || !latest.Online {
		t.Fatalf("node = %+v, want online after a fresh heartbeat", latest)
	}
}
