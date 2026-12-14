package tunnel

import (
	"context"
	"testing"
	"time"
)

func TestHelloAckedOnlyOnHelloFrame(t *testing.T) {
	tr := newFakeTransport()
	cfg := testConfig()
	cfg.UserID = "alice"
	cfg.ExitNodeID = "exit-1"
	m := New(tr, testLogger{}, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	if m.helloAcked.Load() {
		t.Fatal("helloAcked was set before any inbound frame")
	}

	sendFrameToMux(t, tr, &TunnelFrame{Type: FramePing})
	time.Sleep(50 * time.Millisecond)
	if m.helloAcked.Load() {
		t.Fatal("an unrelated PING marked HELLO as acknowledged")
	}

	sendFrameToMux(t, tr, &TunnelFrame{Type: FrameHello, Hello: &Hello{UserID: "alice", ExitNodeID: "exit-1"}})
	waitFor(t, 2*time.Second, "helloAcked after the peer HELLO", func() bool {
		return m.helloAcked.Load()
	})
}
