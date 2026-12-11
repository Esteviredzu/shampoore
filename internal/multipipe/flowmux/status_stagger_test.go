package flowmux

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multipipe/stagger"
	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type flakyTransport struct {
	fakeTransport

	mu        sync.Mutex
	failStart bool
	starts    atomic.Int32
}

func (f *flakyTransport) Start(context.Context) error {
	f.starts.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failStart {
		return errors.New("flaky: dial failed")
	}
	return nil
}

func (f *flakyTransport) failNext(v bool) {
	f.mu.Lock()
	f.failStart = v
	f.mu.Unlock()
}

func TestFlowMuxStaggeredStartFollowsSchedule(t *testing.T) {
	prevStep, prevMin, prevMax := stagger.Step, stagger.JitterMin, stagger.JitterMax
	stagger.Step = 60 * time.Millisecond
	stagger.JitterMin = 10 * time.Millisecond
	stagger.JitterMax = 20 * time.Millisecond
	t.Cleanup(func() {
		stagger.Step, stagger.JitterMin, stagger.JitterMax = prevStep, prevMin, prevMax
	})

	tubes := []*flakyTransport{{}, {}, {}}
	m := testFlowMux(t,
		[]transport.Transport{tubes[0], tubes[1], tubes[2]},
		[]string{"a", "b", "c"})

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	elapsed := time.Since(start)
	defer func() { _ = m.Stop(context.Background()) }()

	if elapsed > 2*stagger.Step {
		t.Fatalf("start blocked for %s: it waited for the whole staggered batch", elapsed)
	}
	if got := countPendingOrConnecting(m); got != 2 {
		t.Fatalf("tubes waiting after start = %d, want 2 (only the first slot is immediate)", got)
	}

	waitAllTubesReady(t, m, 10*time.Second)
	for i, tube := range tubes {
		if tube.starts.Load() != 1 {
			t.Fatalf("tube %d started %d times, want 1", i, tube.starts.Load())
		}
	}
}

func countPendingOrConnecting(m *FlowMux) int {
	n := 0
	for _, sub := range m.MultipipeStatus().Subflows {
		if sub.State == status.StatePending || sub.State == status.StateConnecting {
			n++
		}
	}
	return n
}

func waitAllTubesReady(t *testing.T, m *FlowMux, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ready := 0
		subs := m.MultipipeStatus().Subflows
		for _, sub := range subs {
			if sub.State == status.StateReady {
				ready++
			}
		}
		if len(subs) > 0 && ready == len(subs) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("not every tube became ready: %+v", m.MultipipeStatus().Subflows)
}

func TestFlowMuxStaggerScheduleIsShuffled(t *testing.T) {
	prevStep, prevMin, prevMax := stagger.Step, stagger.JitterMin, stagger.JitterMax
	stagger.Step = 0
	stagger.JitterMin = 0
	stagger.JitterMax = 0
	t.Cleanup(func() {
		stagger.Step, stagger.JitterMin, stagger.JitterMax = prevStep, prevMin, prevMax
	})

	identity := 0
	for attempt := 0; attempt < 12; attempt++ {
		order := dialOrderOnce(t, 5)
		match := true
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
	if identity == 12 {
		t.Fatal("flowmux dialled the tubes in configuration order 12 times in a row")
	}
}

type orderedTransport struct {
	fakeTransport
	idx    int
	shared *orderLog
}

type orderLog struct {
	mu  sync.Mutex
	seq []int
}

func (o *orderedTransport) Start(ctx context.Context) error {
	o.shared.mu.Lock()
	o.shared.seq = append(o.shared.seq, o.idx)
	o.shared.mu.Unlock()
	return o.fakeTransport.Start(ctx)
}

func dialOrderOnce(t *testing.T, n int) []int {
	t.Helper()
	log := &orderLog{}
	transports := make([]transport.Transport, n)
	names := make([]string, n)
	for i := 0; i < n; i++ {
		transports[i] = &orderedTransport{idx: i, shared: log}
		names[i] = "tube"
	}
	m := testFlowMux(t, transports, names)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	waitAllTubesReady(t, m, 5*time.Second)
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	_ = m.Stop(stopCtx)

	log.mu.Lock()
	defer log.mu.Unlock()
	return append([]int(nil), log.seq...)
}

func TestFlowMuxRecoversDeadTube(t *testing.T) {
	prevInterval := recoverInterval
	recoverInterval = 20 * time.Millisecond
	t.Cleanup(func() { recoverInterval = prevInterval })

	flaky := &flakyTransport{}
	flaky.failNext(true)
	healthy := &flakyTransport{}
	m := testFlowMux(t,
		[]transport.Transport{flaky, healthy},
		[]string{"flaky", "healthy"})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		subs := m.MultipipeStatus().Subflows
		if len(subs) == 2 && subs[0].State == status.StateDead && subs[0].LastError != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	subs := m.MultipipeStatus().Subflows
	if len(subs) != 2 {
		t.Fatalf("pool collapsed to %d tubes: a dead tube was dropped", len(subs))
	}
	if subs[0].State != status.StateDead {
		t.Fatalf("failed tube state = %q, want dead", subs[0].State)
	}

	flaky.failNext(false)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if m.MultipipeStatus().Subflows[0].State == status.StateReady {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := m.MultipipeStatus().Subflows[0].State; got != status.StateReady {
		t.Fatalf("recovered tube state = %q, want ready", got)
	}
	if flaky.starts.Load() < 2 {
		t.Fatalf("recoverable tube was started %d times, want >= 2", flaky.starts.Load())
	}

	now := time.Now().UnixNano()
	if cands := m.candidates(now); len(cands) != 2 {
		t.Fatalf("candidates = %d after recovery, want 2", len(cands))
	}
}

func TestFlowMuxDegradedTubeJoinsRotationAgain(t *testing.T) {
	bad := errSendTransport{err: errors.New("subflow down")}
	good := fakeTransport{}
	m := testFlowMux(t, []transport.Transport{bad, good}, []string{"degraded", "healthy"})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()
	waitAllTubesReady(t, m, 5*time.Second)

	m.subflows[1].setState(status.StateDead)

	for i := 0; i < 2; i++ {
		m.subflows[0].failUntil.Store(0)
		if _, err := m.OpenStream(ctx, map[string]any{}); err == nil {
			t.Fatal("open on the broken tube unexpectedly succeeded")
		}
	}

	if got := m.subflows[0].stateName(); got != status.StateDegraded {
		t.Fatalf("internal state after repeated open failures = %q, want degraded", got)
	}
	if got := m.MultipipeStatus().Subflows[0].State; got != status.StateReady {
		t.Fatalf("reported state after repeated open failures = %q, want ready", got)
	}

	sf := m.subflows[0]
	sf.setReady()
	if got := sf.stateName(); got != status.StateReady {
		t.Fatalf("state after recovery = %q, want ready", got)
	}
	if sf.openFails.Load() != 0 {
		t.Fatalf("openFails = %d after recovery, want 0", sf.openFails.Load())
	}
}

func TestFlowMuxStatusReportsPendingAndConnecting(t *testing.T) {
	m := testFlowMux(t, []transport.Transport{fakeTransport{}, fakeTransport{}}, []string{"a", "b"})
	m.subflows[0].setState(status.StatePending)
	m.subflows[1].setState(status.StateConnecting)
	m.stateMu.Lock()
	m.starting = true
	m.stateMu.Unlock()
	t.Cleanup(func() {
		m.stateMu.Lock()
		m.starting = false
		m.stateMu.Unlock()
	})

	got := m.MultipipeStatus()
	if got.Mode != status.ModeFlowMux {
		t.Fatalf("mode = %q, want flowmux", got.Mode)
	}
	if got.Subflows[0].State != status.StatePending {
		t.Fatalf("state = %q, want pending", got.Subflows[0].State)
	}
	if got.Subflows[1].State != status.StateConnecting {
		t.Fatalf("state = %q, want connecting", got.Subflows[1].State)
	}
}

func TestFlowMuxStatusIsStoppedBeforeStart(t *testing.T) {
	m := testFlowMux(t, []transport.Transport{fakeTransport{}}, []string{"a"})
	if got := m.MultipipeStatus(); got.Mode != status.ModeFlowMux || len(got.Subflows) != 0 {
		t.Fatalf("status before start = %+v", got)
	}
}

func TestFlowMuxStatusNeverReportsDegraded(t *testing.T) {
	flagged := &degradedTransport{}
	m := testFlowMux(t,
		[]transport.Transport{fakeTransport{}, flagged},
		[]string{"plain", "degraded-transport"})
	flagged.degraded.Store(true)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	for _, sf := range m.subflowList() {
		sf.setState(status.StateDegraded)
		sf.openFails.Store(int64(degradedOpenFailures))
	}

	for _, sub := range m.MultipipeStatus().Subflows {
		if sub.State == status.StateDegraded {
			t.Fatalf("%s leaked the internal degraded flag into the app-facing status", sub.Name)
		}
		if sub.State != status.StateReady {
			t.Fatalf("%s state = %q, want ready for a live tube", sub.Name, sub.State)
		}
	}

	allowed := map[string]bool{
		status.StatePending:    true,
		status.StateConnecting: true,
		status.StateReady:      true,
		status.StateDead:       true,
	}
	for _, sub := range m.MultipipeStatus().Subflows {
		if !allowed[sub.State] {
			t.Fatalf("%s state = %q is not one of the four user-facing states", sub.Name, sub.State)
		}
	}
}

type gatedTransport struct {
	fakeTransport

	entered chan struct{}
	release chan struct{}
	once    sync.Once

	mu    sync.Mutex
	start time.Time
}

func newGatedTransport() *gatedTransport {
	return &gatedTransport{entered: make(chan struct{}, 1), release: make(chan struct{})}
}

func (g *gatedTransport) Start(ctx context.Context) error {
	g.mu.Lock()
	g.start = time.Now()
	g.mu.Unlock()
	select {
	case g.entered <- struct{}{}:
	default:
	}
	select {
	case <-g.release:
		return g.fakeTransport.Start(ctx)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *gatedTransport) unblock() { g.once.Do(func() { close(g.release) }) }

func TestFlowMuxStatusPassesThroughPendingAndConnecting(t *testing.T) {
	prevStep, prevMin, prevMax := stagger.Step, stagger.JitterMin, stagger.JitterMax
	stagger.Step = 600 * time.Millisecond
	stagger.JitterMin = 0
	stagger.JitterMax = 0
	t.Cleanup(func() {
		stagger.Step, stagger.JitterMin, stagger.JitterMax = prevStep, prevMin, prevMax
	})

	const tubes = 3
	gates := make([]*gatedTransport, tubes)
	transports := make([]transport.Transport, tubes)
	names := make([]string, tubes)
	for i := range gates {
		gates[i] = newGatedTransport()
		transports[i] = gates[i]
		names[i] = status.Label(i, "tube")
	}
	m := testFlowMux(t, transports, names)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	defer func() { _ = m.Stop(context.Background()) }()

	started := make(chan error, 1)
	go func() { started <- m.Start(ctx) }()

	firstDialing := -1
	timeout := time.After(10 * time.Second)
waitDial:
	for {
		for i := range gates {
			select {
			case <-gates[i].entered:
				firstDialing = i
				break waitDial
			default:
			}
		}
		select {
		case <-timeout:
			t.Fatal("no tube began dialling")
		case <-time.After(time.Millisecond):
		}
	}

	tubeState := func(idx int) string { return m.subflows[idx].stateName() }

	if got := tubeState(firstDialing); got != status.StateConnecting {
		t.Fatalf("dialing tube state = %q, want connecting", got)
	}

	deferred := 0
	for i := range gates {
		if i == firstDialing {
			continue
		}
		if got := tubeState(i); got != status.StatePending {
			t.Fatalf("deferred tube %d state = %q, want pending", i, got)
		}
		deferred++
	}
	if deferred != tubes-1 {
		t.Fatalf("deferred tubes = %d, want %d", deferred, tubes-1)
	}

	gates[firstDialing].unblock()
	select {
	case err := <-started:
		if err != nil {
			t.Fatalf("start: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("flowmux start did not return")
	}
	for i := range gates {
		if i == firstDialing {
			continue
		}
		if got := tubeState(i); got != status.StatePending {
			t.Fatalf("deferred tube %d state after start = %q, want pending", i, got)
		}
	}

	for i := range gates {
		if i == firstDialing {
			continue
		}
		select {
		case <-gates[i].entered:
		case <-time.After(15 * time.Second):
			t.Fatalf("deferred tube %d never dialled", i)
		}
		if got := tubeState(i); got != status.StateConnecting {
			t.Fatalf("deferred tube %d state at dial time = %q, want connecting", i, got)
		}
		gates[i].unblock()
	}

	waitAllTubesReady(t, m, 15*time.Second)
}
