package bond

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

func compressRetrySchedule(t *testing.T) {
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

type gatedFlakyTransport struct {
	*flakyPipeTransport

	active *atomic.Int32
	peak   *atomic.Int32

	mu      sync.Mutex
	starts  int
	failAll bool
}

func newGatedFlaky(active, peak *atomic.Int32) *gatedFlakyTransport {
	return &gatedFlakyTransport{
		flakyPipeTransport: newFlakyPipeTransport(),
		active:             active,
		peak:               peak,
	}
}

func (g *gatedFlakyTransport) Start(ctx context.Context) error {
	cur := g.active.Add(1)
	for {
		observed := g.peak.Load()
		if cur <= observed || g.peak.CompareAndSwap(observed, cur) {
			break
		}
	}
	time.Sleep(3 * time.Millisecond)
	g.active.Add(-1)

	g.mu.Lock()
	g.starts++
	fail := g.failAll
	g.mu.Unlock()
	if fail {
		return context.DeadlineExceeded
	}
	return g.flakyPipeTransport.Start(ctx)
}

func (g *gatedFlakyTransport) setFailAll(fail bool) {
	g.mu.Lock()
	g.failAll = fail
	g.mu.Unlock()
}

func (g *gatedFlakyTransport) startCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.starts
}

func (g *gatedFlakyTransport) RestartTransport(ctx context.Context) error {
	return g.Start(ctx)
}

func (g *gatedFlakyTransport) TransportGeneration() uint32 { return g.flakyPipeTransport.gen.Load() }

func TestBondTubeRestartsAreSerializedByTheRetryGate(t *testing.T) {
	compressRetrySchedule(t)
	prevSupervise := superviseInterval
	superviseInterval = 5 * time.Millisecond
	t.Cleanup(func() { superviseInterval = prevSupervise })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var active, peak atomic.Int32
	names := []string{"0-silo", "1-raw_ws", "2-jellyfin"}
	tubes := make([]tubeLike, len(names))
	flaky := make([]*gatedFlakyTransport, len(names))
	for i := range names {
		flaky[i] = newGatedFlaky(&active, &peak)
		tubes[i] = flaky[i]
	}

	bc := NewBondConn(ctx, names, tubes, testLogger{})
	defer func() { _ = bc.Close() }()
	gate := retry.New()
	gate.Engage()
	bc.retryGate = gate

	for _, g := range flaky {
		g.breakPipe()
	}

	waitFor(t, 15*time.Second, "every tube to be restarted", func() bool {
		for _, g := range flaky {
			if g.startCount() == 0 {
				return false
			}
		}
		return true
	})
	if got := peak.Load(); got != 1 {
		t.Fatalf("peak concurrent tube restarts = %d, want 1 (the retry queue must serialize them)", got)
	}
}

func TestBondRestartBackoffIsHonoured(t *testing.T) {
	compressRetrySchedule(t)
	prevSupervise := superviseInterval
	superviseInterval = 2 * time.Millisecond
	t.Cleanup(func() { superviseInterval = prevSupervise })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var active, peak atomic.Int32
	tube := newGatedFlaky(&active, &peak)
	tube.setFailAll(true)

	bc := NewBondConn(ctx, []string{"0-silo"}, []tubeLike{tube}, testLogger{})
	defer func() { _ = bc.Close() }()
	gate := retry.New()
	gate.Engage()
	bc.retryGate = gate

	tube.breakPipe()

	waitFor(t, 10*time.Second, "the first restart attempt", func() bool {
		return tube.startCount() >= 1
	})

	first := tube.startCount()
	time.Sleep(60 * time.Millisecond)
	attempts := tube.startCount() - first

	if attempts > 12 {
		t.Fatalf("%d restart attempts in 60ms: the restart backoff is not applied", attempts)
	}
	if attempts == 0 {
		t.Fatal("a failing tube stopped retrying entirely")
	}
}

func TestBondStartSerializationEngagesOnSuccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	gate := retry.New()
	if gate.Engaged() {
		t.Fatal("a fresh gate must be inert")
	}

	ready := newReadyBarrier(0)
	other := newReadyBarrier(time.Hour)

	m, err := NewMux(
		[]transport.Transport{ready, other},
		[]string{"0-raw_ws", "1-livekit"},
		testLogger{},
	)
	if err != nil {
		t.Fatalf("new mux: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()
	m.SetRetryGate(gate)

	startErr := make(chan error, 1)
	go func() { startErr <- m.Start(ctx) }()
	ready.unblockStart()
	other.unblockStart()

	select {
	case err := <-startErr:
		if err != nil {
			t.Fatalf("start: %v", err)
		}
	case <-time.After(startReadyBudget + 5*time.Second):
		t.Fatal("start blocked")
	}

	if !gate.Engaged() {
		t.Fatal("a successful start did not engage the retry gate: later reconnects would stay parallel")
	}
}
