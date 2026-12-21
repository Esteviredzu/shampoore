package httpstream

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/retry"
)

func compressColdStartGate(t *testing.T) {
	t.Helper()
	prevStep, prevMin, prevMax := retry.SlotStep, retry.SlotJitterMin, retry.SlotJitterMax
	prevBase, prevMaxBackoff := retry.BaseBackoff, retry.MaxBackoff
	prevHold := retry.HoldLimit
	retry.SlotStep = 2 * time.Millisecond
	retry.SlotJitterMin = 0
	retry.SlotJitterMax = time.Millisecond
	retry.BaseBackoff = 5 * time.Millisecond
	retry.MaxBackoff = 20 * time.Millisecond
	retry.HoldLimit = 5 * time.Second
	t.Cleanup(func() {
		retry.SlotStep, retry.SlotJitterMin, retry.SlotJitterMax = prevStep, prevMin, prevMax
		retry.BaseBackoff, retry.MaxBackoff = prevBase, prevMaxBackoff
		retry.HoldLimit = prevHold
	})
}

func newColdStartClient(key string) *Client {
	return &Client{
		cfg:          ClientConfig{ReconnectDelay: time.Millisecond, ReconnectMax: 2 * time.Millisecond},
		recvCh:       make(chan recvItem, 4),
		downlinkUpCh: make(chan struct{}),
		retryKey:     key,
	}
}

func TestColdStartDownlinkDoesNotSignalReset(t *testing.T) {
	c := newColdStartClient("httpstream/a.example")
	if c.downlinkUp.Load() {
		t.Fatal("a fresh client must not be considered up")
	}

	select {
	case item := <-c.recvCh:
		t.Fatalf("unexpected receive item on a fresh client: %+v", item)
	default:
	}
	if c.resetPending.Load() {
		t.Fatal("resetPending set on a fresh client")
	}

	c.markDownlinkUp()
	if !c.downlinkUp.Load() {
		t.Fatal("markDownlinkUp did not report the downlink as up")
	}
}

func TestDecoyWaitsForTheFirstDownlink(t *testing.T) {
	c := newColdStartClient("httpstream/a.example")

	select {
	case <-c.downlinkReady():
		t.Fatal("the downlink reported ready before any successful pass")
	default:
	}

	c.markDownlinkUp()
	select {
	case <-c.downlinkReady():
	case <-time.After(time.Second):
		t.Fatal("markDownlinkUp did not close the ready channel")
	}

	c.downlinkUp.Store(false)
	c.downlinkUpOnce = sync.Once{}
	c.downlinkUpCh = make(chan struct{})
	select {
	case <-c.downlinkReady():
		t.Fatal("the ready channel survived a restart still closed")
	default:
	}
}

func TestColdStartRecoveryIsSerializedByTheSharedGate(t *testing.T) {
	compressColdStartGate(t)
	gate := retry.New()

	clients := []*Client{
		newColdStartClient("httpstream/a.example"),
		newColdStartClient("httpstream/b.example"),
		newColdStartClient("httpstream/c.example"),
	}
	for _, c := range clients {
		c.SetRetryGate(gate)
	}

	first, _, err := clients[0].acquireRetry(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	first(errors.New("tls handshake timeout"))

	var active atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	for _, c := range clients {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, _, err := c.acquireRetry(context.Background())
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			if n := active.Add(1); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(3 * time.Millisecond)
			active.Add(-1)
			release(nil)
		}()
	}
	wg.Wait()

	if peak.Load() != 1 {
		t.Fatalf("peak concurrent recoveries = %d, want 1", peak.Load())
	}
}

func TestUplinkRetryTakesTheGateOnlyAfterAFailure(t *testing.T) {
	compressColdStartGate(t)
	gate := retry.New()
	gate.Engage()

	c := newColdStartClient("httpstream/a.example")
	c.SetRetryGate(gate)

	release, wait, err := c.acquireRetry(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	if wait > time.Millisecond {
		t.Fatalf("the free slot made the caller wait %s", wait)
	}
	release(nil)
}

func TestDownlinkReleasesTheSlotOnceHeadersArrive(t *testing.T) {
	compressColdStartGate(t)
	gate := retry.New()
	gate.Engage()

	c := newColdStartClient("httpstream/a.example")
	c.SetRetryGate(gate)

	attempt, _, err := c.acquireRetry(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	c.setDownlinkAttemptRelease(attempt)

	c.releaseDownlinkAttempt(nil)

	done := make(chan time.Duration, 1)
	begin := time.Now()
	go func() {
		release, _, err := gate.Acquire(context.Background(), "httpstream/b.example")
		if err != nil {
			t.Errorf("acquire: %v", err)
			done <- -1
			return
		}
		release(nil)
		done <- time.Since(begin)
	}()
	select {
	case elapsed := <-done:
		if elapsed > 100*time.Millisecond {
			t.Fatalf("the second transport queued for %s behind a live stream", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a live downlink parked the runtime-wide queue")
	}
}
