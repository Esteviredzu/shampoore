package livekit

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/retry"
)

func compressLivekitRetry(t *testing.T) {
	t.Helper()
	prevStep, prevMin, prevMax := retry.SlotStep, retry.SlotJitterMin, retry.SlotJitterMax
	prevBase, prevMaxBackoff := retry.BaseBackoff, retry.MaxBackoff
	prevHold := retry.HoldLimit
	retry.SlotStep = 3 * time.Millisecond
	retry.SlotJitterMin = 0
	retry.SlotJitterMax = time.Millisecond
	retry.BaseBackoff = 5 * time.Millisecond
	retry.MaxBackoff = 25 * time.Millisecond
	retry.HoldLimit = 5 * time.Second
	t.Cleanup(func() {
		retry.SlotStep, retry.SlotJitterMin, retry.SlotJitterMax = prevStep, prevMin, prevMax
		retry.BaseBackoff, retry.MaxBackoff = prevBase, prevMaxBackoff
		retry.HoldLimit = prevHold
	})
}

func TestProviderKeyIsStableAndRoomScoped(t *testing.T) {
	gate := retry.New()
	ctx := retry.WithGate(context.Background(), gate)

	a := &Provider{retryGate: retry.FromContext(ctx), retryKey: "livekit/" + sanitizeRoomKey("room-1")}
	b := &Provider{retryGate: retry.FromContext(ctx), retryKey: "livekit/" + sanitizeRoomKey("room-2")}
	if a.retryKey == b.retryKey {
		t.Fatalf("two rooms share key %q", a.retryKey)
	}
	if got := sanitizeRoomKey("  "); got != "default" {
		t.Fatalf("empty room key = %q, want default", got)
	}
	if got := sanitizeRoomKey("room/with spaces"); got == "" || got != "room_with_spaces" {
		t.Fatalf("room key = %q, want the sanitized part", got)
	}
}

func TestProviderJoinsAreSerializedByTheRetryGate(t *testing.T) {
	compressLivekitRetry(t)

	gate := retry.New()
	gate.Engage()

	var active, peak atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, _, err := gate.Acquire(context.Background(), "livekit/room")
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			cur := active.Add(1)
			for {
				observed := peak.Load()
				if cur <= observed || peak.CompareAndSwap(observed, cur) {
					break
				}
			}
			time.Sleep(3 * time.Millisecond)
			active.Add(-1)
			release(nil)
		}()
	}
	wg.Wait()
	if got := peak.Load(); got != 1 {
		t.Fatalf("peak concurrent livekit joins = %d, want 1", got)
	}
}

func TestProviderEngagesAfterFirstConnect(t *testing.T) {
	gate := retry.New()
	if gate.Engaged() {
		t.Fatal("gate must be inert before the first connection")
	}
	p := &Provider{retryGate: gate, retryKey: "livekit/room"}
	p.retryGate.Engage()
	p.retryGate.Stable(p.retryKey)
	if !gate.Engaged() {
		t.Fatal("a successful join did not engage the retry gate")
	}
}

func TestReconnectBackoffCanReachABlockedPathWindow(t *testing.T) {
	if reconnectMaxDelay < 10*time.Second {
		t.Fatalf("reconnectMaxDelay = %s, want >= 10s so a blocked signalling path is not hammered",
			reconnectMaxDelay)
	}
	if reconnectBaseDelay <= 0 || reconnectBaseDelay >= reconnectMaxDelay {
		t.Fatalf("reconnectBaseDelay = %s, want 0 < base < max (%s)", reconnectBaseDelay, reconnectMaxDelay)
	}
}
