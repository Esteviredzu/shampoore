package livekit

import (
	"testing"
)

func TestReconnectToANewPeerRestartsTheSecureSession(t *testing.T) {
	h := newPeerChangeHarness(t)
	if ok, _ := h.simulatePeerJoin("server-1"); !ok {
		t.Fatal("the first peer was not adopted")
	}
	for i := 0; i < 4; i++ {
		h.queueFrame(t, "frame-for-the-old-exit")
	}

	resetsBefore := h.resets.Load()
	p := &Provider{logger: nopLogger{}}
	p.afterReconnect(h.pipe, true, "server-1", "server-2")

	if got := h.resets.Load() - resetsBefore; got != 1 {
		t.Fatalf("peer change fired %d session resets, want 1", got)
	}
	if got := len(h.pipe.outbound); got != 0 {
		t.Fatalf("%d frames addressed to the previous peer survived the reconnect", got)
	}
	if got := h.pipe.outboundBytes.Load(); got != 0 {
		t.Fatalf("byte budget after the reconnect = %d, want 0", got)
	}
}

func TestReconnectToTheSamePeerKeepsTheSecureSession(t *testing.T) {
	h := newPeerChangeHarness(t)
	if ok, _ := h.simulatePeerJoin("server-1"); !ok {
		t.Fatal("the first peer was not adopted")
	}
	h.queueFrame(t, "in-flight")

	resetsBefore := h.resets.Load()
	p := &Provider{logger: nopLogger{}}
	p.afterReconnect(h.pipe, true, "server-1", "server-1")

	if got := h.resets.Load() - resetsBefore; got != 0 {
		t.Fatalf("same-peer reconnect fired %d session resets, want 0", got)
	}
	if got := len(h.pipe.outbound); got != 1 {
		t.Fatalf("same-peer reconnect dropped the queued frame (queue=%d)", got)
	}
}

func TestReconnectWithoutAPeerDefersTheReset(t *testing.T) {
	h := newPeerChangeHarness(t)
	if ok, _ := h.simulatePeerJoin("server-1"); !ok {
		t.Fatal("the first peer was not adopted")
	}

	resetsBefore := h.resets.Load()
	p := &Provider{logger: nopLogger{}}
	p.afterReconnect(h.pipe, true, "server-1", "")

	if got := h.resets.Load() - resetsBefore; got != 0 {
		t.Fatalf("an empty remote fired %d session resets, want 0", got)
	}
}

func TestFirstConnectDoesNotTouchTheSecureSession(t *testing.T) {
	h := newPeerChangeHarness(t)

	resetsBefore := h.resets.Load()
	p := &Provider{logger: nopLogger{}}
	p.afterReconnect(h.pipe, false, "", "server-1")

	if got := h.resets.Load() - resetsBefore; got != 0 {
		t.Fatalf("first connect fired %d session resets, want 0", got)
	}
}

func TestPeerLeftClearsTheIdentityTheReconnectCompares(t *testing.T) {
	h := newPeerChangeHarness(t)
	if ok, _ := h.simulatePeerJoin("server-1"); !ok {
		t.Fatal("the first peer was not adopted")
	}
	if got := h.pipe.GetRemoteID(); got != "server-1" {
		t.Fatalf("pinned remote = %q, want server-1", got)
	}

	h.pipe.PeerLeft()
	if got := h.pipe.GetRemoteID(); got != "" {
		t.Fatalf("remote = %q after PeerLeft, want an empty id", got)
	}
}
