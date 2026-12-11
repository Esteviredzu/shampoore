package bond

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multipipe/stagger"
	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type timedBarrierTransport struct {
	*barrierTransport

	mu    sync.Mutex
	start time.Time
}

func newTimedBarrier() *timedBarrierTransport {
	return &timedBarrierTransport{barrierTransport: newBarrierTransport(nil)}
}

func (t *timedBarrierTransport) Start(ctx context.Context) error {
	t.mu.Lock()
	t.start = time.Now()
	t.mu.Unlock()
	return t.barrierTransport.Start(ctx)
}

func (t *timedBarrierTransport) startedAt() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.start
}

func TestBondStaggeredStartUsesTheSharedSchedule(t *testing.T) {
	prevStep, prevMin, prevMax := stagger.Step, stagger.JitterMin, stagger.JitterMax
	stagger.Step = 50 * time.Millisecond
	stagger.JitterMin = 10 * time.Millisecond
	stagger.JitterMax = 20 * time.Millisecond
	t.Cleanup(func() {
		stagger.Step, stagger.JitterMin, stagger.JitterMax = prevStep, prevMin, prevMax
	})

	const tubes = 3
	paths := make([]*timedBarrierTransport, tubes)
	transports := make([]transport.Transport, tubes)
	names := make([]string, tubes)
	for i := range paths {
		paths[i] = newTimedBarrier()
		transports[i] = paths[i]
		names[i] = "tube"
	}

	mux, err := NewMux(transports, names, testLogger{})
	if err != nil {
		t.Fatalf("new mux: %v", err)
	}
	defer func() { _ = mux.Stop(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	begin := time.Now()
	started := make(chan error, 1)
	go func() { started <- mux.Start(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && countStarted(paths) < 1 {
		time.Sleep(5 * time.Millisecond)
	}

	stopReleasing := make(chan struct{})
	go func() {
		for {
			select {
			case <-stopReleasing:
				return
			default:
			}
			for _, p := range paths {
				p.unblock()
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	defer close(stopReleasing)

	select {
	case err := <-started:
		if err != nil {
			t.Fatalf("start: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("bond start did not return")
	}
	if elapsed := time.Since(begin); elapsed > 4*stagger.Step {
		t.Fatalf("bond start blocked %s: it waited for the whole staggered pool", elapsed)
	}

	starts := collectStartTimes(paths)
	if len(starts) != tubes {
		t.Fatalf("only %d/%d tubes dialled", len(starts), tubes)
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i].Before(starts[j]) })
	for i := 1; i < len(starts); i++ {
		if gap := starts[i].Sub(starts[i-1]); gap <= 0 {
			t.Fatalf("tube %d dialled before tube %d: the schedule is not cumulative", i, i-1)
		}
	}

	if span := starts[len(starts)-1].Sub(starts[0]); span < 2*stagger.Step {
		t.Fatalf("dial span = %s, want >= %s", span, 2*stagger.Step)
	}
}

func TestBondStaggerOrderIsShuffled(t *testing.T) {
	prevStep, prevMin, prevMax := stagger.Step, stagger.JitterMin, stagger.JitterMax
	stagger.Step = 0
	stagger.JitterMin = 0
	stagger.JitterMax = 0
	t.Cleanup(func() {
		stagger.Step, stagger.JitterMin, stagger.JitterMax = prevStep, prevMin, prevMax
	})

	identity := 0
	for attempt := 0; attempt < 10; attempt++ {
		paths := make([]*timedBarrierTransport, 5)
		transports := make([]transport.Transport, 5)
		names := make([]string, 5)
		for i := range paths {
			paths[i] = newTimedBarrier()
			transports[i] = paths[i]
			names[i] = fmt.Sprintf("%d-tube", i)
		}
		mux, err := NewMux(transports, names, testLogger{})
		if err != nil {
			t.Fatalf("new mux: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		started := make(chan error, 1)
		go func() { started <- mux.Start(ctx) }()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) && countStarted(paths) < len(paths) {
			for _, p := range paths {
				p.unblock()
			}
			time.Sleep(time.Millisecond)
		}
		for _, p := range paths {
			p.unblock()
		}
		cancel()
		_ = mux.Stop(context.Background())
		<-started

		order := dialOrder(paths)
		match := len(order) == len(paths)
		for i, idx := range order {
			if i != idx {
				match = false
				break
			}
		}
		if match {
			identity++
		}
	}
	if identity == 10 {
		t.Fatal("bond dialled the tubes in configuration order 10 times in a row")
	}
}

func dialOrder(paths []*timedBarrierTransport) []int {
	type entry struct {
		idx int
		at  time.Time
	}
	var entries []entry
	for i, p := range paths {
		if at := p.startedAt(); !at.IsZero() {
			entries = append(entries, entry{idx: i, at: at})
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].at.Before(entries[j].at) })
	out := make([]int, len(entries))
	for i, e := range entries {
		out[i] = e.idx
	}
	return out
}

func countStarted(paths []*timedBarrierTransport) int {
	n := 0
	for _, p := range paths {
		if !p.startedAt().IsZero() {
			n++
		}
	}
	return n
}

func collectStartTimes(paths []*timedBarrierTransport) []time.Time {
	var out []time.Time
	for _, p := range paths {
		if at := p.startedAt(); !at.IsZero() {
			out = append(out, at)
		}
	}
	return out
}

func TestBondStatusReportsEveryState(t *testing.T) {
	paths := []*barrierTransport{
		newBarrierTransport(nil),
		newBarrierTransport(nil),
		newBarrierTransport(nil),
	}
	names := []string{"0-raw_ws", "1-silo", "2-livekit"}
	mux, err := NewMux(
		[]transport.Transport{paths[0], paths[1], paths[2]},
		names,
		testLogger{},
	)
	if err != nil {
		t.Fatalf("new mux: %v", err)
	}

	snap := mux.MultipipeStatus()
	if snap.Mode != status.ModeBond {
		t.Fatalf("mode = %q, want bond", snap.Mode)
	}
	if len(snap.Subflows) != 0 {
		t.Fatalf("subflows before start = %d, want 0", len(snap.Subflows))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started := make(chan error, 1)
	go func() { started <- mux.Start(ctx) }()

	for _, p := range paths {
		select {
		case <-p.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("a subflow did not enter Start")
		}
	}
	for _, p := range paths {
		p.unblock()
	}
	if err := <-started; err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = mux.Stop(context.Background()) }()

	conn := mux.session.acquire()
	if conn == nil {
		t.Fatal("no bond connection")
	}

	waitForSnapshots(t, mux, func(subs []status.Subflow) bool { return len(subs) == 3 })

	got := mux.MultipipeStatus()
	for _, sub := range got.Subflows {
		if sub.Name != status.CleanName(sub.Name) {
			t.Fatalf("status exposes the internal index prefix: %q", sub.Name)
		}
		if sub.State != status.StateReady {
			t.Fatalf("%s state = %q, want ready after start", sub.Name, sub.State)
		}
	}

	target := conn.sched.list()[1]
	conn.sched.MarkDead(target, errors.New("simulated receive error"))
	waitForSnapshots(t, mux, func(subs []status.Subflow) bool {
		for _, sub := range subs {
			if sub.Name == status.CleanName(target.name) && sub.State == status.StateDead {
				return sub.LastError != ""
			}
		}
		return false
	})

	conn.sched.MarkAlive(target)
	conn.sched.MarkParked(target, time.Minute)
	waitForSnapshots(t, mux, func(subs []status.Subflow) bool {
		for _, sub := range subs {
			if sub.Name == status.CleanName(target.name) {
				return sub.State == status.StateReady
			}
		}
		return false
	})

	conn.sched.MarkAlive(target)
	waitForSnapshots(t, mux, func(subs []status.Subflow) bool {
		for _, sub := range subs {
			if sub.Name == status.CleanName(target.name) && sub.State == status.StateReady {
				return true
			}
		}
		return false
	})
}

func waitForSnapshots(t *testing.T, mux *Mux, ok func([]status.Subflow) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ok(mux.MultipipeStatus().Subflows) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("status never matched: %+v", mux.MultipipeStatus().Subflows)
}

func TestBondStatusKeepsEveryLiveTubeReady(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	names := []string{"0-raw_ws", "1-jellyfin", "2-livekit", "3-silo"}
	transports := make([]transport.Transport, len(names))
	paths := make([]*barrierTransport, len(names))
	for i := range names {
		paths[i] = newBarrierTransport(nil)
		transports[i] = paths[i]
	}

	mux, err := NewMux(transports, names, testLogger{})
	if err != nil {
		t.Fatalf("new mux: %v", err)
	}
	defer func() { _ = mux.Stop(context.Background()) }()

	started := make(chan error, 1)
	go func() { started <- mux.Start(ctx) }()
	for _, p := range paths {
		select {
		case <-p.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("a subflow did not enter Start")
		}
	}
	for _, p := range paths {
		p.unblock()
	}
	if err := <-started; err != nil {
		t.Fatalf("start: %v", err)
	}

	conn := mux.session.acquire()
	if conn == nil {
		t.Fatal("no bond connection")
	}

	subs := conn.sched.list()
	if len(subs) != len(names) {
		t.Fatalf("scheduler has %d tubes, want %d", len(subs), len(names))
	}
	rtts := []time.Duration{40 * time.Millisecond, 60 * time.Millisecond, 90 * time.Millisecond, 120 * time.Millisecond}
	for i, sf := range subs {
		conn.sched.RecordRTT(sf, rtts[i%len(rtts)])
	}

	waitForSnapshots(t, mux, func(entries []status.Subflow) bool {
		if len(entries) != len(names) {
			return false
		}
		ready := 0
		for _, entry := range entries {
			if entry.State == status.StateReady {
				ready++
			}
		}
		return ready == len(names)
	})

	for _, entry := range mux.MultipipeStatus().Subflows {
		if entry.State != status.StateReady {
			t.Fatalf("%s (rtt=%dms) state = %q, want ready for a live tube",
				entry.Name, entry.RTTMs, entry.State)
		}
	}
}

func TestBondStatusPendingUntilSlotOpens(t *testing.T) {
	prevStep, prevMin, prevMax := stagger.Step, stagger.JitterMin, stagger.JitterMax
	stagger.Step = 1500 * time.Millisecond
	stagger.JitterMin = 0
	stagger.JitterMax = 0
	t.Cleanup(func() {
		stagger.Step, stagger.JitterMin, stagger.JitterMax = prevStep, prevMin, prevMax
	})

	const tubes = 3
	paths := make([]*timedBarrierTransport, tubes)
	transports := make([]transport.Transport, tubes)
	names := make([]string, tubes)
	for i := range paths {
		paths[i] = newTimedBarrier()
		transports[i] = paths[i]
		names[i] = status.Label(i, "tube")
	}
	mux, err := NewMux(transports, names, testLogger{})
	if err != nil {
		t.Fatalf("new mux: %v", err)
	}
	defer func() { _ = mux.Stop(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	started := make(chan error, 1)
	go func() { started <- mux.Start(ctx) }()

	for {
		entered := 0
		for _, p := range paths {
			if !p.startedAt().IsZero() {
				entered++
			}
		}
		if entered > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, p := range paths {
		p.unblock()
	}
	select {
	case err := <-started:
		if err != nil {
			t.Fatalf("start: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("bond start did not return")
	}

	snapshot := mux.MultipipeStatus().Subflows
	if len(snapshot) != tubes {
		t.Fatalf("subflows = %d, want %d", len(snapshot), tubes)
	}
	pending := 0
	for _, sub := range snapshot {
		switch sub.State {
		case status.StatePending:
			pending++
		case status.StateConnecting, status.StateReady:
		case status.StateDead:
			t.Fatalf("%s reported dead during the start phase", sub.Name)
		default:
			t.Fatalf("%s has unexpected state %q", sub.Name, sub.State)
		}
	}
	if pending == 0 {
		t.Fatalf("no tube is pending right after Start: %+v", snapshot)
	}

	waitForSnapshots(t, mux, func(subs []status.Subflow) bool {
		if len(subs) != tubes {
			return false
		}
		for _, sub := range subs {
			if sub.State == status.StatePending {
				return false
			}
		}
		return true
	})
	waitForSnapshots(t, mux, func(subs []status.Subflow) bool {
		if len(subs) != tubes {
			return false
		}
		for _, sub := range subs {
			if sub.State != status.StateReady {
				return false
			}
		}
		return true
	})
}
