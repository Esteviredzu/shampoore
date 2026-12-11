package bond

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type flakyPipeTransport struct {
	mu sync.Mutex

	starts atomic.Int32
	stops  atomic.Int32
	gen    atomic.Uint32

	broken chan struct{}
	in     chan []byte
}

func newFlakyPipeTransport() *flakyPipeTransport {
	return &flakyPipeTransport{in: make(chan []byte, 256)}
}

func (f *flakyPipeTransport) Start(context.Context) error {
	f.starts.Add(1)
	f.gen.Add(1)
	f.mu.Lock()
	f.broken = nil
	f.mu.Unlock()
	return nil
}

func (f *flakyPipeTransport) Stop(context.Context) error {
	f.stops.Add(1)
	f.breakPipe()
	return nil
}

func (f *flakyPipeTransport) Send(ctx context.Context, data []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func (f *flakyPipeTransport) Receive(ctx context.Context) ([]byte, error) {
	for {
		f.mu.Lock()
		broken := f.broken
		f.mu.Unlock()
		if broken != nil {
			select {
			case <-broken:
				return nil, transport.ErrPipeReset
			default:
			}
		}
		select {
		case data := <-f.in:
			return data, nil
		case <-broken:
			return nil, transport.ErrPipeReset
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):

		}
	}
}

func (f *flakyPipeTransport) MaxMessageSize() int   { return 12000 }
func (f *flakyPipeTransport) BytesDelivered() int64 { return 0 }
func (f *flakyPipeTransport) BytesAcked() int64     { return 0 }

func (f *flakyPipeTransport) breakPipe() {
	f.mu.Lock()
	if f.broken == nil {
		f.broken = make(chan struct{})
		close(f.broken)
	}
	f.mu.Unlock()
}

type restartingTube struct {
	tr *flakyPipeTransport
}

func (t *restartingTube) Send(ctx context.Context, data []byte) error {
	return t.tr.Send(ctx, data)
}

func (t *restartingTube) Receive(ctx context.Context) ([]byte, error) {
	return t.tr.Receive(ctx)
}

func (t *restartingTube) MaxMessageSize() int { return t.tr.MaxMessageSize() }

func (t *restartingTube) RestartTransport(ctx context.Context) error {
	if err := t.tr.Stop(ctx); err != nil {
		return err
	}
	return t.tr.Start(ctx)
}

func (t *restartingTube) TransportGeneration() uint32 { return t.tr.gen.Load() }

func TestBondRestartsTubeOnPipeReset(t *testing.T) {
	prevSupervise := superviseInterval
	superviseInterval = 10 * time.Millisecond
	t.Cleanup(func() { superviseInterval = prevSupervise })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	flaky := newFlakyPipeTransport()
	tube := &restartingTube{tr: flaky}

	bc := NewBondConn(ctx, []string{"0-silo"}, []tubeLike{tube}, testLogger{})
	defer func() { _ = bc.Close() }()

	flaky.breakPipe()

	waitFor(t, 10*time.Second, "transport restart after ErrPipeReset", func() bool {
		return flaky.starts.Load() >= 1 && flaky.stops.Load() >= 1
	})

	flaky.breakPipe()
	waitFor(t, 10*time.Second, "second transport restart", func() bool {
		return flaky.stops.Load() >= 2
	})
}

func TestReadLoopPreservesConcreteReceiveError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	const cause = "silo: list objects: connection refused"
	bc := NewBondConn(ctx, []string{"0-silo"}, []tubeLike{&failingReadTube{err: errors.New(cause)}}, testLogger{})
	defer func() { _ = bc.Close() }()

	waitFor(t, 5*time.Second, "reader to record the concrete failure", func() bool {
		for _, snap := range bc.sched.Snapshot() {
			return snap.LastError != ""
		}
		return false
	})

	snaps := bc.sched.Snapshot()
	if len(snaps) != 1 {
		t.Fatalf("odd snapshot: %+v", snaps)
	}
	if got := snaps[0].LastError; got != cause {
		t.Fatalf("last_error = %q, want the concrete cause %q (the defer must not overwrite it)", got, cause)
	}
}

type failingReadTube struct{ err error }

func (*failingReadTube) Send(context.Context, []byte) error { return nil }
func (t *failingReadTube) Receive(context.Context) ([]byte, error) {
	return nil, t.err
}
func (*failingReadTube) MaxMessageSize() int { return 12000 }

func TestStateForMapsOnlyRealProblems(t *testing.T) {
	tests := []struct {
		name       string
		snap       SubflowSnapshot
		hasSnap    bool
		startState string
		everReady  bool
		want       string
	}{
		{
			name:      "live tube with a worse RTT stays ready",
			hasSnap:   true,
			snap:      SubflowSnapshot{SRTT: 900 * time.Millisecond, Penalty: 5.0, EverReady: true},
			everReady: true,
			want:      status.StateReady,
		},
		{
			name:      "parked tube is still ready",
			hasSnap:   true,
			snap:      SubflowSnapshot{Parked: true, EverReady: true},
			everReady: true,
			want:      status.StateReady,
		},
		{
			name:      "demoted tube is still ready",
			hasSnap:   true,
			snap:      SubflowSnapshot{Demoted: true, EverReady: true},
			everReady: true,
			want:      status.StateReady,
		},
		{
			name:      "transport Degraded is still ready",
			hasSnap:   true,
			snap:      SubflowSnapshot{Degraded: true, EverReady: true},
			everReady: true,
			want:      status.StateReady,
		},
		{
			name:      "dead after having worked is dead",
			hasSnap:   true,
			snap:      SubflowSnapshot{Dead: true, EverReady: true},
			everReady: true,
			want:      status.StateDead,
		},
		{
			name:      "dead while being restarted is connecting",
			hasSnap:   true,
			snap:      SubflowSnapshot{Dead: true, Restarting: true, EverReady: true},
			everReady: true,
			want:      status.StateConnecting,
		},
		{
			name:      "dead before ever working is connecting",
			hasSnap:   true,
			snap:      SubflowSnapshot{Dead: true},
			everReady: false,
			want:      status.StateConnecting,
		},
		{
			name:       "never ready with a pending slot is pending",
			hasSnap:    true,
			snap:       SubflowSnapshot{},
			startState: status.StatePending,
			want:       status.StatePending,
		},
		{
			name:       "never ready with a connecting slot is connecting",
			hasSnap:    true,
			snap:       SubflowSnapshot{},
			startState: status.StateConnecting,
			want:       status.StateConnecting,
		},
		{
			name:       "no snapshot keeps the pending dial state",
			hasSnap:    false,
			startState: status.StatePending,
			want:       status.StatePending,
		},
		{
			name:       "no snapshot with empty state is connecting",
			hasSnap:    false,
			startState: "",
			want:       status.StateConnecting,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := stateFor(tc.snap, tc.hasSnap, tc.startState, tc.everReady); got != tc.want {
				t.Fatalf("stateFor(%+v, hasSnap=%v, %q, everReady=%v) = %q, want %q",
					tc.snap, tc.hasSnap, tc.startState, tc.everReady, got, tc.want)
			}
		})
	}
}

func TestKeepaliveSendDoesNotReviveADeadTube(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cons := NewBondConn(ctx, []string{"0-silo"}, []tubeLike{&acceptingTube{}}, testLogger{})
	defer func() { _ = cons.Close() }()

	sf := cons.sched.list()[0]
	cons.sched.MarkDead(sf, transport.ErrPipeReset)
	if !cons.sched.isDead(sf) {
		t.Fatal("tube is not dead after MarkDead")
	}

	cons.sendKeepalive(sf, false)
	if !cons.sched.isDead(sf) {
		t.Fatal("a successful keepalive send revived a dead tube: this is the dead<->ready flapping")
	}

	cons.markAlive(sf)
	if cons.sched.isDead(sf) {
		t.Fatal("an inbound frame did not revive the tube")
	}
}

type acceptingTube struct{}

func (*acceptingTube) Send(context.Context, []byte) error { return nil }
func (*acceptingTube) Receive(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (*acceptingTube) MaxMessageSize() int { return 12000 }

func TestStateForShowsARepairingTubeAsConnecting(t *testing.T) {
	snap := SubflowSnapshot{Dead: true, EverReady: true, Restarting: true}
	if got := stateFor(snap, true, status.StateReady, true); got != status.StateConnecting {
		t.Fatalf("state = %q, want %q while the transport is being restarted", got, status.StateConnecting)
	}
}

func TestBondStatusNeverReportsDegraded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	names := []string{"0-raw_ws", "1-jellyfin", "2-livekit", "3-silo"}
	paths := make([]*barrierTransport, len(names))
	transports := make([]transport.Transport, len(names))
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

	conn.sched.MarkParked(subs[1], time.Minute)
	subs[2].quarantineUntil.Store(time.Now().Add(time.Minute).UnixNano())
	conn.sched.RecordRTT(subs[3], 900*time.Millisecond)
	conn.sched.RecordRTT(subs[0], 20*time.Millisecond)

	waitFor(t, 5*time.Second, "all tubes reported", func() bool {
		return len(mux.MultipipeStatus().Subflows) == len(names)
	})

	allowed := map[string]bool{
		status.StatePending:    true,
		status.StateConnecting: true,
		status.StateReady:      true,
		status.StateDead:       true,
	}
	for _, sub := range mux.MultipipeStatus().Subflows {
		if sub.State == status.StateDegraded {
			t.Fatalf("%s leaked the internal degraded flag into the app-facing status", sub.Name)
		}
		if !allowed[sub.State] {
			t.Fatalf("%s state = %q is not one of the four user-facing states", sub.Name, sub.State)
		}
		if sub.State != status.StateReady {
			t.Fatalf("%s state = %q, want ready: routing penalties are not a defect", sub.Name, sub.State)
		}
	}
}
