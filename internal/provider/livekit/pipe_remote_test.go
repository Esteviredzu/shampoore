package livekit

import (
	"context"
	"testing"
)

func TestPeerJoinedKeepsThePinnedRemote(t *testing.T) {
	p := newPipe(nil, "topic", "")
	defer func() { _ = p.Stop(context.Background()) }()

	if !p.PeerJoined("exit-1") {
		t.Fatal("first peer join was not reported as new")
	}
	if p.PeerJoined("intruder") {
		t.Fatal("a second participant was reported as a new peer")
	}
	if got := p.GetRemoteID(); got != "exit-1" {
		t.Fatalf("remote id = %q, want exit-1", got)
	}

	p.PushIncoming([]byte("payload"), "exit-1")
	if got := len(p.recvCh); got != 1 {
		t.Fatalf("packet from the pinned peer was dropped: %d", got)
	}
	p.PushIncoming([]byte("foreign"), "intruder")
	if got := len(p.recvCh); got != 1 {
		t.Fatalf("packet from a foreign participant reached the queue: %d", got)
	}
}

func TestAdoptFirstPacketIsConsumedOnce(t *testing.T) {
	p := newPipe(nil, "topic", "")
	p.SetAdoptFirstPacket(true)
	defer func() { _ = p.Stop(context.Background()) }()

	p.PushIncoming([]byte("hello"), "mobile-client")
	if got := p.GetRemoteID(); got != "mobile-client" {
		t.Fatalf("remote id = %q, want mobile-client", got)
	}

	p.SetAdoptFirstPacket(true)
	p.PushIncoming([]byte("intruder"), "someone-else")
	if got := p.GetRemoteID(); got != "mobile-client" {
		t.Fatalf("re-armed adoption let a foreign sender take over: %q", got)
	}
}

func TestPipeRestartsAfterStop(t *testing.T) {
	p := newPipe(nil, "topic", "")
	ctx := context.Background()

	if err := p.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := p.Start(ctx); err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer func() { _ = p.Stop(ctx) }()

	if p.isClosed() {
		t.Fatal("restarted pipe reports itself as closed")
	}

	p.PushIncoming([]byte("after-restart"), "peer")
	got, err := p.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("receive after restart: %v", err)
	}
	if string(got) != "after-restart" {
		t.Fatalf("payload = %q, want after-restart", got)
	}
}
