package idle

import (
	"context"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Unix(1_700_000_000, 0)}
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.t = f.t.Add(d)
	f.mu.Unlock()
}

func newTestController(clock *fakeClock) *Controller {
	return NewWithOptions(Options{
		IdleAfter:     15 * time.Second,
		DrainFor:      time.Second,
		DeepIdleAfter: 5 * time.Minute,
		ByteFloor:     1024,
		Now:           clock.Now,
	})
}

func TestEntersIdleAfterSilence(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)

	if c.State() != Active {
		t.Fatalf("fresh controller = %s, want active", c.State())
	}

	clock.Advance(14 * time.Second)
	c.Tick()
	if c.State() != Active {
		t.Fatalf("after 14s = %s, want active", c.State())
	}

	clock.Advance(time.Second)
	c.Tick()
	if c.State() != Draining {
		t.Fatalf("after 15s = %s, want draining", c.State())
	}
	clock.Advance(2 * time.Second)
	c.Tick()
	if c.State() != Idle {
		t.Fatalf("after drain window = %s, want idle", c.State())
	}

	clock.Advance(5 * time.Minute)
	c.Tick()
	if c.State() != DeepIdle {
		t.Fatalf("after 5m = %s, want deep_idle", c.State())
	}
}

func TestDownloadKeepsActiveWithScreenOff(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)

	c.SetScreenOff(true)
	if c.State() != DeepIdle {
		t.Fatalf("screen off with no work = %s, want deep_idle", c.State())
	}

	c.SetDownloading(true)
	if c.State() != Active {
		t.Fatalf("downloading with screen off = %s, want active", c.State())
	}

	for i := 0; i < 10; i++ {
		clock.Advance(time.Minute)
		c.Tick()
		if c.State() != Active {
			t.Fatalf("minute %d: download went to %s", i, c.State())
		}
	}

	c.SetDownloading(false)
	if c.State() != DeepIdle {
		t.Fatalf("after download with screen off = %s, want deep_idle", c.State())
	}
}

func TestActiveStreamsAndQueuedBytesKeepActive(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)
	c.SetScreenOff(true)

	c.SetActiveStreams(1)
	if c.State() != Active {
		t.Fatalf("active stream = %s, want active", c.State())
	}
	c.SetActiveStreams(0)
	if c.State() != DeepIdle {
		t.Fatalf("no streams = %s, want deep_idle", c.State())
	}

	c.SetQueuedBytes(64 << 10)
	if c.State() != Active {
		t.Fatalf("queued bytes = %s, want active", c.State())
	}
	clock.Advance(5 * time.Minute)
	c.Tick()
	if c.State() != Active {
		t.Fatalf("still-queued write = %s, want active", c.State())
	}
	c.SetQueuedBytes(0)
	if c.State() != DeepIdle {
		t.Fatalf("queue drained = %s, want deep_idle", c.State())
	}
}

func TestObserveWakesFromIdleImmediately(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)

	clock.Advance(5 * time.Minute)
	c.Tick()
	if c.State() != DeepIdle {
		t.Fatalf("setup state = %s", c.State())
	}

	wakeCh := c.Wake()
	woke := make(chan struct{})
	go func() {
		select {
		case <-wakeCh:
			close(woke)
		case <-time.After(2 * time.Second):
		}
	}()

	start := time.Now()
	c.Observe(0, 4096)
	if elapsed := time.Since(start); elapsed > 5*time.Millisecond {
		t.Fatalf("Observe took %s to return", elapsed)
	}
	if c.State() != Active {
		t.Fatalf("after Observe = %s, want active", c.State())
	}
	select {
	case <-woke:
	case <-time.After(time.Second):
		t.Fatal("Wake did not fire on Observe")
	}
}

func TestPokeWakesFasterThan5ms(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)
	clock.Advance(5 * time.Minute)
	c.Tick()
	if c.State() != DeepIdle {
		t.Fatalf("setup state = %s", c.State())
	}

	done := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		if err := c.WaitActive(context.Background()); err != nil {
			return
		}
		done <- time.Since(start)
	}()

	time.Sleep(2 * time.Millisecond)

	start := time.Now()
	c.Poke()
	select {
	case elapsed := <-done:
		if elapsed > 5*time.Millisecond {
			t.Fatalf("WaitActive took %s after Poke", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitActive did not return after Poke")
	}
	if total := time.Since(start); total > 50*time.Millisecond {
		t.Fatalf("Poke round trip = %s", total)
	}
	if c.State() != Active {
		t.Fatalf("state after Poke = %s", c.State())
	}
}

func TestKeepaliveNoiseDoesNotPostponeIdle(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)

	for i := 0; i < 20; i++ {
		clock.Advance(time.Second)
		c.Observe(20, 20)
		c.Tick()
	}
	if c.State() == Active {
		t.Fatalf("state after 20s of keepalive-sized ticks = %s, want idle-or-deeper", c.State())
	}
	if c.State() != Idle && c.State() != DeepIdle && c.State() != Draining {
		t.Fatalf("unexpected state %s", c.State())
	}

	c.Observe(4096, 0)
	if c.State() != Active {
		t.Fatalf("state after real payload = %s, want active", c.State())
	}
}

func TestSubscribersSeeTransitions(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)

	var mu sync.Mutex
	var seen []State
	unsub := c.Subscribe(func(s State) {
		mu.Lock()
		seen = append(seen, s)
		mu.Unlock()
	})
	defer unsub()

	c.SetScreenOff(true)
	c.SetScreenOff(false)
	mu.Lock()
	states := append([]State(nil), seen...)
	mu.Unlock()

	if len(states) != 2 {
		t.Fatalf("subscriber saw %d transitions (%v), want 2", len(states), states)
	}
	if states[0] != DeepIdle || states[1] != Active {
		t.Fatalf("subscriber saw %v, want [deep_idle active]", states)
	}
}

func TestInstalledControllerIsShared(t *testing.T) {
	prev := Current()
	c := newTestController(newFakeClock())
	Install(c)
	defer Install(prev)

	if Current() != c {
		t.Fatal("Current did not return the installed controller")
	}
	if CurrentState() != Active {
		t.Fatalf("CurrentState = %s", CurrentState())
	}
	Uninstall(c)
	if Current() == c {
		t.Fatal("Uninstall left the controller installed")
	}
}

func TestApplyCarriesSamplerFields(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)
	c.SetScreenOff(true)

	c.Apply(Sample{Downloading: true})
	if c.State() != Active {
		t.Fatalf("downloading sample = %s", c.State())
	}
	c.Apply(Sample{ActiveStreams: 2, QueuedBytes: 1})
	if !c.Downloading() && c.State() != Active {
		t.Fatalf("stream sample = %s", c.State())
	}
	c.Apply(Sample{})
	if c.State() != DeepIdle {
		t.Fatalf("empty sample with screen off = %s", c.State())
	}
}

func TestRunSamplesUntilContextCancel(t *testing.T) {
	c := NewWithOptions(Options{SampleEvery: 2 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	var calls sync.WaitGroup
	calls.Add(1)
	var mu sync.Mutex
	n := 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx, 2*time.Millisecond, func() Sample {
			mu.Lock()
			n++
			mu.Unlock()
			return Sample{}
		})
	}()
	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after cancel")
	}
	mu.Lock()
	got := n
	mu.Unlock()
	if got == 0 {
		t.Fatal("Run never sampled")
	}
}

func TestInteractiveTrafficKeepsSessionActive(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)

	for i := 0; i < 24; i++ {
		clock.Advance(5 * time.Second)
		c.ObserveInteractive(1, 0)
		c.Tick()
	}
	if got := c.State(); got != Active {
		t.Fatalf("state with interactive traffic = %v, want active", got)
	}
}

func TestPassiveTrafficStillGoesIdle(t *testing.T) {
	clock := newFakeClock()
	c := newTestController(clock)

	for i := 0; i < 24; i++ {
		clock.Advance(5 * time.Second)
		c.Observe(1, 0)
		c.Tick()
	}
	if got := c.State(); got < Idle {
		t.Fatalf("state with passive keepalive traffic = %v, want idle or deeper", got)
	}
}
