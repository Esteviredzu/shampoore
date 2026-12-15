package retry

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func compressSchedule(t *testing.T) {
	t.Helper()
	prev := struct {
		step, jmin, jmax time.Duration
		base, max        time.Duration
		frac, stable     float64
		hold             time.Duration
	}{SlotStep, SlotJitterMin, SlotJitterMax, BaseBackoff, MaxBackoff,
		BackoffJitterFrac, float64(StableAfter), HoldLimit}
	SlotStep = time.Millisecond
	SlotJitterMin = 0
	SlotJitterMax = 2 * time.Millisecond
	BaseBackoff = 5 * time.Millisecond
	MaxBackoff = 40 * time.Millisecond
	BackoffJitterFrac = 0
	StableAfter = 20 * time.Millisecond
	HoldLimit = 200 * time.Millisecond
	t.Cleanup(func() {
		SlotStep, SlotJitterMin, SlotJitterMax = prev.step, prev.jmin, prev.jmax
		BaseBackoff, MaxBackoff = prev.base, prev.max
		BackoffJitterFrac = prev.frac
		StableAfter = time.Duration(prev.stable)
		HoldLimit = prev.hold
	})
}

func TestDisabledGateDoesNotSerialize(t *testing.T) {
	compressSchedule(t)
	g := New()

	var active atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			done, wait, err := g.Acquire(context.Background(), "k")
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			if wait != 0 {
				t.Errorf("disabled gate waited %s", wait)
			}
			if n := active.Add(1); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(2 * time.Millisecond)
			active.Add(-1)
			done(nil)
		}()
	}
	wg.Wait()
	if peak.Load() < 2 {
		t.Fatalf("disabled gate serialized attempts (peak=%d): a cold start must stay parallel", peak.Load())
	}
}

func TestEngagedGateRunsOneAttemptAtATime(t *testing.T) {
	compressSchedule(t)
	g := New()
	g.Engage()

	var active atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	const workers = 6
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			done, _, err := g.Acquire(context.Background(), "k")
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			if n := active.Add(1); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(2 * time.Millisecond)
			active.Add(-1)
			done(nil)
		}()
	}
	wg.Wait()
	if peak.Load() != 1 {
		t.Fatalf("peak concurrent attempts = %d, want 1", peak.Load())
	}
}

func TestGateBackoffGrowsAndResetsOnSuccess(t *testing.T) {
	compressSchedule(t)
	g := New()
	g.Engage()

	ctx := context.Background()
	first, _, err := g.Acquire(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	first(errors.New("dial failed"))

	begin := time.Now()
	second, wait, err := g.Acquire(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if wait < BaseBackoff-time.Millisecond {
		t.Fatalf("wait after one failure = %s, want >= %s", wait, BaseBackoff)
	}
	if elapsed := time.Since(begin); elapsed < BaseBackoff {
		t.Fatalf("acquire returned after %s, want >= %s", elapsed, BaseBackoff)
	}
	second(errors.New("dial failed"))

	third, wait, err := g.Acquire(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}

	if wait < 2*BaseBackoff-time.Millisecond {
		t.Fatalf("wait after two failures = %s, want >= %s", wait, 2*BaseBackoff)
	}
	third(nil)

	entries := g.Snapshot()
	if len(entries) != 1 || entries[0].Failures != 0 {
		t.Fatalf("failure series not reset after success: %+v", entries)
	}

	fourth, wait, err := g.Acquire(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if wait >= BaseBackoff {
		t.Fatalf("a healthy key would wait %s, want no per-key backoff", wait)
	}
	fourth(nil)
}

func TestGateBackoffIsCapped(t *testing.T) {
	compressSchedule(t)
	g := New()
	g.Engage()
	ctx := context.Background()

	for i := 0; i < 12; i++ {
		done, _, err := g.Acquire(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		done(errors.New("nope"))
	}
	entries := g.Snapshot()
	if len(entries) != 1 {
		t.Fatalf("entries = %+v", entries)
	}
	remaining := time.Until(entries[0].NextAt)
	if remaining > MaxBackoff+50*time.Millisecond {
		t.Fatalf("backoff = %s, want <= %s", remaining, MaxBackoff)
	}
}

func TestPokeClearsBackoffButKeepsSerialization(t *testing.T) {
	compressSchedule(t)
	g := New()
	g.Engage()

	done, _, err := g.Acquire(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}
	done(errors.New("offline"))

	g.Poke()
	begin := time.Now()
	afterPoke, _, err := g.Acquire(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(begin); elapsed >= BaseBackoff {
		t.Fatalf("poke did not clear the backoff: waited %s", elapsed)
	}
	afterPoke(nil)

	var active atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			run, _, err := g.Acquire(context.Background(), "k")
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			if n := active.Add(1); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(2 * time.Millisecond)
			active.Add(-1)
			run(nil)
		}()
	}
	g.Poke()
	wg.Wait()
	if peak.Load() != 1 {
		t.Fatalf("peak concurrent attempts after Poke = %d, want 1", peak.Load())
	}
}

func TestAcquireHonoursContextCancellation(t *testing.T) {
	compressSchedule(t)
	g := New()
	g.Engage()

	hold, _, err := g.Acquire(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer hold(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, _, err := g.Acquire(ctx, "b"); !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("acquire err = %v, want a context error", err)
	}

	hold(nil)
	next, _, err := g.Acquire(context.Background(), "b")
	if err != nil {
		t.Fatalf("queue stayed blocked after a cancelled waiter: %v", err)
	}
	next(nil)
}

func TestHoldExpiryReleasesTheSlot(t *testing.T) {
	compressSchedule(t)
	HoldLimit = 30 * time.Millisecond
	g := New()
	g.Engage()

	if _, _, err := g.Acquire(context.Background(), "wedged"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done, _, err := g.Acquire(ctx, "next")
	if err != nil {
		t.Fatalf("a wedged hold blocked the queue forever: %v", err)
	}
	done(nil)

	late, _, err := g.Acquire(context.Background(), "third")
	if err != nil {
		t.Fatal(err)
	}
	late(nil)
}

func TestDisengageDropsTheQueue(t *testing.T) {
	compressSchedule(t)
	g := New()
	g.Engage()
	if _, _, err := g.Acquire(context.Background(), "wedged"); err != nil {
		t.Fatal(err)
	}

	released := make(chan error, 1)
	go func() {
		_, _, err := g.Acquire(context.Background(), "waiting")
		released <- err
	}()
	time.Sleep(5 * time.Millisecond)
	g.Disengage()

	select {
	case err := <-released:
		if err != nil {
			t.Fatalf("waiter failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Disengage did not release a waiting attempt")
	}
	if g.Engaged() {
		t.Fatal("gate is still engaged")
	}
}

func TestStableResetsFailuresOnlyAfterHealthyWindow(t *testing.T) {
	compressSchedule(t)
	StableAfter = 25 * time.Millisecond
	g := New()
	g.Engage()

	done, _, err := g.Acquire(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}
	done(nil)

	fail, _, err := g.Acquire(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}
	fail(errors.New("flap"))
	g.Stable("k")
	if entries := g.Snapshot(); len(entries) != 1 || entries[0].Failures == 0 {
		t.Fatalf("Stable reset a fresh failure: %+v", entries)
	}

	time.Sleep(40 * time.Millisecond)
	g.Stable("k")
	if entries := g.Snapshot(); len(entries) != 1 || entries[0].Failures != 0 {
		t.Fatalf("Stable did not reset after the window: %+v", entries)
	}
}

func TestGateIsolatesKeysBackoff(t *testing.T) {
	compressSchedule(t)
	g := New()
	g.Engage()
	ctx := context.Background()

	failing, _, err := g.Acquire(ctx, "bad")
	if err != nil {
		t.Fatal(err)
	}
	failing(errors.New("bad"))

	begin := time.Now()
	healthy, _, err := g.Acquire(ctx, "good")
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(begin); elapsed >= BaseBackoff {
		t.Fatalf("a healthy key inherited another key's backoff: %s", elapsed)
	}
	healthy(nil)
}

func TestNilGateIsInert(t *testing.T) {
	var g *Gate
	done, wait, err := g.Acquire(context.Background(), "k")
	if err != nil || wait != 0 {
		t.Fatalf("nil gate returned err=%v wait=%s", err, wait)
	}
	done(nil)
	g.Engage()
	g.Poke()
	g.Disengage()
	g.Stable("k")
	if g.Engaged() {
		t.Fatal("nil gate reported engaged")
	}
	if entries := g.Snapshot(); entries != nil {
		t.Fatalf("nil gate snapshot = %+v", entries)
	}
}

func TestContextCarriesGate(t *testing.T) {
	g := New()
	ctx := WithGate(context.Background(), g)
	if got := FromContext(ctx); got != g {
		t.Fatalf("FromContext = %p, want %p", got, g)
	}
	if got := FromContext(context.Background()); got != nil {
		t.Fatalf("FromContext(background) = %p, want nil", got)
	}
	if ctx := WithGate(context.Background(), nil); FromContext(ctx) != nil {
		t.Fatal("WithGate(nil) attached a gate")
	}
}

func TestGateEngagesOnTheFirstColdStartFailure(t *testing.T) {
	compressSchedule(t)
	g := New()
	if g.Engaged() {
		t.Fatal("a fresh gate must be inert")
	}

	first, wait, err := g.Acquire(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	if wait != 0 {
		t.Fatalf("an inert gate made the first attempt wait %s", wait)
	}
	if g.Engaged() {
		t.Fatal("acquiring a slot must not engage the gate")
	}

	first(errors.New("tls handshake timeout"))
	if !g.Engaged() {
		t.Fatal("the first failure did not engage the gate: the retry burst would stay parallel")
	}

	var active atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			run, _, err := g.Acquire(context.Background(), "a")
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			if n := active.Add(1); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(2 * time.Millisecond)
			active.Add(-1)
			run(nil)
		}()
	}
	wg.Wait()
	if peak.Load() != 1 {
		t.Fatalf("peak concurrent attempts after a cold-start failure = %d, want 1", peak.Load())
	}
}

func TestPokeKeepsTheInterAttemptSpacing(t *testing.T) {
	compressSchedule(t)
	g := New()
	g.Engage()

	first, _, err := g.Acquire(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}
	first(errors.New("offline"))

	g.Poke()
	begin := time.Now()
	second, _, err := g.Acquire(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}

	if elapsed := time.Since(begin); elapsed < SlotStep {
		t.Fatalf("poke released the next attempt after %s, want at least one slot step (%s)", elapsed, SlotStep)
	}
	second(nil)
}
