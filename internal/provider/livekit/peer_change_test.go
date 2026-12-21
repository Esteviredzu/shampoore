package livekit

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

type peerChangeHarness struct {
	pipe    *Pipe
	resets  atomic.Int64
	started bool
}

func newPeerChangeHarness(t *testing.T) *peerChangeHarness {
	t.Helper()
	p := newPipe(nil, "topic", "")
	p.UpdateLocal(&lksdk.LocalParticipant{})

	h := &peerChangeHarness{pipe: p}

	p.SetPeerResetHandler(func() { h.resets.Add(1) })
	t.Cleanup(func() { _ = p.Stop(context.Background()) })
	return h
}

func (h *peerChangeHarness) start(t *testing.T) {
	t.Helper()
	if err := h.pipe.Start(context.Background()); err != nil {
		t.Fatalf("start pipe: %v", err)
	}
	h.started = true
}

func (h *peerChangeHarness) simulatePeerJoin(identity string) (bool, int) {
	if !h.pipe.PeerJoined(identity) {
		return false, 0
	}
	dropped := h.pipe.DrainOutbound()
	h.pipe.firePeerReset()
	return true, dropped
}

func (h *peerChangeHarness) simulatePeerLeave() {
	h.pipe.PeerLeft()
	h.pipe.firePeerReset()
}

func (h *peerChangeHarness) queueFrame(t *testing.T, payload string) {
	t.Helper()
	select {
	case h.pipe.outbound <- outboundItem{data: []byte(payload)}:
		h.pipe.outboundBytes.Add(int64(len(payload)))
	default:
		t.Fatalf("publish queue was unexpectedly full")
	}
}

func TestPeerChangeResetsSessionAndDropsStaleFrames(t *testing.T) {
	h := newPeerChangeHarness(t)

	if ok, _ := h.simulatePeerJoin("server-1"); !ok {
		t.Fatal("first peer was not adopted")
	}
	for i := 0; i < 5; i++ {
		h.queueFrame(t, "old-session-frame")
	}
	if got := h.pipe.outboundBytes.Load(); got == 0 {
		t.Fatal("stale frames were not queued")
	}

	h.simulatePeerLeave()
	if got := h.pipe.GetRemoteID(); got != "" {
		t.Fatalf("remote id after leave = %q, want empty", got)
	}

	if got := len(h.pipe.outbound); got != 0 {
		t.Fatalf("%d stale frames survived the leave", got)
	}

	ok, _ := h.simulatePeerJoin("server-2")
	if !ok {
		t.Fatal("server-2 was not adopted")
	}
	if got := h.pipe.GetRemoteID(); got != "server-2" {
		t.Fatalf("remote id after join = %q, want server-2", got)
	}

	if got := h.resets.Load(); got < 2 {
		t.Fatalf("secure session resets = %d, want at least 2 (leave + join)", got)
	}

	if got := len(h.pipe.outbound); got != 0 {
		t.Fatalf("%d stale frames survived the peer change", got)
	}
	if got := h.pipe.outboundBytes.Load(); got != 0 {
		t.Fatalf("outbound byte budget after drain = %d, want 0", got)
	}
}

func TestPeerChangeKeepsThePipeUsable(t *testing.T) {
	rec := stubPublish(t, func([]byte, int) error { return nil })

	h := newPeerChangeHarness(t)
	h.start(t)
	h.simulatePeerJoin("server-1")
	h.queueFrame(t, "old-session-frame")

	h.simulatePeerLeave()
	h.simulatePeerJoin("server-2")

	if err := h.pipe.SendMessage(context.Background(), []byte("new-session-frame"), ""); err != nil {
		t.Fatalf("send after peer change: %v", err)
	}
	rec.waitFor(t, 1)

	payloads := rec.payloads()
	if string(payloads[len(payloads)-1]) != "new-session-frame" {
		t.Fatalf("last published frame = %q, want the new session frame", payloads[len(payloads)-1])
	}
}

func TestPeerLeftDropsQueuedFrames(t *testing.T) {
	h := newPeerChangeHarness(t)
	h.simulatePeerJoin("server-1")
	for i := 0; i < 4; i++ {
		h.queueFrame(t, "stale")
	}

	h.pipe.PeerLeft()

	if got := len(h.pipe.outbound); got != 0 {
		t.Fatalf("%d frames survived PeerLeft", got)
	}
	if got := h.pipe.outboundBytes.Load(); got != 0 {
		t.Fatalf("byte budget after PeerLeft = %d, want 0", got)
	}
}

func TestPublishWorkerReleasesTheByteBudget(t *testing.T) {
	rec := stubPublish(t, func([]byte, int) error { return nil })

	h := newPeerChangeHarness(t)
	h.simulatePeerJoin("server-1")
	h.start(t)

	const frames = 200
	payload := "payload-frame"
	for i := 0; i < frames; i++ {
		if err := h.pipe.SendMessage(context.Background(), []byte(payload), ""); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	rec.waitFor(t, frames)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if h.pipe.outboundBytes.Load() == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("outbound byte budget = %d after %d frames, want 0 (leaking)",
		h.pipe.outboundBytes.Load(), frames)
}

func TestSendMessageSurvivesABudgetExhaustingBurst(t *testing.T) {
	stubPublish(t, func([]byte, int) error { return nil })

	h := newPeerChangeHarness(t)
	h.simulatePeerJoin("server-1")
	h.start(t)

	chunk := make([]byte, h.pipe.MaxMessageSize())
	frames := (maxOutboundBytes / len(chunk)) * 2

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < frames; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := h.pipe.SendMessage(ctx, chunk, "")
			cancel()
			if err != nil {
				t.Errorf("send %d: %v", i, err)
				return
			}
		}
	}()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatalf("writer parked: %d of %d frames queued (budget=%d)",
			frames, frames, h.pipe.outboundBytes.Load())
	}
}

func TestDrainOutboundOnEmptyQueue(t *testing.T) {
	h := newPeerChangeHarness(t)
	if got := h.pipe.DrainOutbound(); got != 0 {
		t.Fatalf("DrainOutbound on an empty queue dropped %d frames", got)
	}
	if got := h.pipe.outboundBytes.Load(); got != 0 {
		t.Fatalf("byte budget = %d, want 0", got)
	}
}
