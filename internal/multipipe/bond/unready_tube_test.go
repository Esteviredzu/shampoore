package bond

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type unreadyTransport struct {
	*barrierTransport

	lastErr string
}

func newUnreadyTransport(lastErr string) *unreadyTransport {
	return &unreadyTransport{barrierTransport: newBarrierTransport(nil), lastErr: lastErr}
}

func (t *unreadyTransport) Ready() <-chan struct{} { return make(chan struct{}) }

func (t *unreadyTransport) LastError() string { return t.lastErr }

func (t *unreadyTransport) unblockStart() { t.barrierTransport.unblock() }

func TestBondStatusNeverReportsAnUnreadyTubeAsReady(t *testing.T) {
	prev := startReadyBudget
	startReadyBudget = 100 * time.Millisecond
	t.Cleanup(func() { startReadyBudget = prev })

	const joinErr = "livekit: connect: 502 Bad Gateway"

	unready := newUnreadyTransport(joinErr)
	ready := newReadyBarrier(0)

	m, err := NewMux(
		[]transport.Transport{unready, ready},
		[]string{"0-livekit", "1-raw_ws"},
		testLogger{},
	)
	if err != nil {
		t.Fatalf("new mux: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	startErr := make(chan error, 1)
	go func() { startErr <- m.Start(ctx) }()
	unready.unblockStart()
	ready.unblockStart()

	select {
	case err := <-startErr:
		if err != nil {
			t.Fatalf("start: %v", err)
		}
	case <-time.After(startReadyBudget + 5*time.Second):
		t.Fatal("bond start blocked on a tube that never becomes ready")
	}

	waitForSnapshots(t, m, func(subs []status.Subflow) bool { return len(subs) == 2 })

	got := m.MultipipeStatus()
	byName := make(map[string]status.Subflow, len(got.Subflows))
	for _, sub := range got.Subflows {
		byName[sub.Name] = sub
	}

	livekit, ok := byName["livekit"]
	if !ok {
		t.Fatalf("livekit tube missing from the status: %+v", got.Subflows)
	}
	if livekit.State == status.StateReady {
		t.Fatalf("a tube that never became ready was reported as ready: %+v", livekit)
	}
	if livekit.State != status.StateConnecting && livekit.State != status.StateDead {
		t.Fatalf("state = %q, want connecting or dead", livekit.State)
	}
	if !strings.Contains(livekit.LastError, "502") {
		t.Fatalf("last_error = %q, want the concrete connect failure", livekit.LastError)
	}

	if ws := byName["raw_ws"]; ws.State != status.StateReady {
		t.Fatalf("the ready tube is not ready: %+v", ws)
	}
}

func TestStateForKeepsUnreadyTubesConnecting(t *testing.T) {

	snap := SubflowSnapshot{LastError: "livekit: connect: 502 Bad Gateway"}
	for _, startState := range []string{status.StateReady, status.StateConnecting, ""} {
		if got := stateFor(snap, true, startState, false); got != status.StateConnecting {
			t.Fatalf("stateFor(%q, everReady=false) = %q, want connecting", startState, got)
		}
	}

	if got := stateFor(snap, true, status.StatePending, false); got != status.StatePending {
		t.Fatalf("stateFor(pending, everReady=false) = %q, want pending", got)
	}

	if got := stateFor(snap, true, status.StateConnecting, true); got != status.StateReady {
		t.Fatalf("stateFor(confirmed) = %q, want ready", got)
	}
}

func TestAddSubflowDoesNotConfirmAnUnreadyTube(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tube := &acceptingTube{}
	cons := NewBondConn(ctx, []string{"0-livekit"}, []tubeLike{tube}, testLogger{})
	defer func() { _ = cons.Close() }()

	if !cons.addSubflow("0-livekit", tube, false) {
		t.Fatal("addSubflow rejected a live tube")
	}
	sf := cons.sched.list()[0]
	if sf.confirmed.Load() || sf.everReady.Load() {
		t.Fatal("an unready tube was marked confirmed/everReady")
	}

	cons.noteReadySubflow("0-livekit")
	if !sf.everReady.Load() {
		t.Fatal("noteReadySubflow did not record the readiness proof")
	}
	if sf.confirmed.Load() {
		t.Fatal("readiness proof must not confirm liveness without inbound traffic")
	}
}

func TestTubeLastErrorReadsReadyError(t *testing.T) {
	if got := tubeLastError(nil); got != "" {
		t.Fatalf("nil transport error = %q", got)
	}

	wrapped := transport.NewAsyncStart(&failingStartTransport{err: errors.New("livekit: connect: 502 Bad Gateway")})
	_ = wrapped.Start(context.Background())
	select {
	case <-wrapped.Ready():
	case <-time.After(2 * time.Second):
		t.Fatal("async bootstrap did not finish")
	}
	if got := tubeLastError(wrapped); !strings.Contains(got, "502") {
		t.Fatalf("tubeLastError = %q, want the bootstrap error", got)
	}

	if got := tubeLastError(&lastErrorTransport{msg: "dial tcp: connection refused"}); got != "dial tcp: connection refused" {
		t.Fatalf("tubeLastError = %q", got)
	}
}

type failingStartTransport struct{ err error }

func (f *failingStartTransport) Start(context.Context) error { return f.err }
func (f *failingStartTransport) Stop(context.Context) error  { return nil }
func (f *failingStartTransport) Send(context.Context, []byte) error {
	return nil
}
func (f *failingStartTransport) Receive(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (f *failingStartTransport) MaxMessageSize() int   { return 12000 }
func (f *failingStartTransport) BytesDelivered() int64 { return 0 }
func (f *failingStartTransport) BytesAcked() int64     { return 0 }
func (f *failingStartTransport) LastError() string     { return f.err.Error() }

type lastErrorTransport struct{ msg string }

func (l *lastErrorTransport) Start(context.Context) error { return nil }
func (l *lastErrorTransport) Stop(context.Context) error  { return nil }
func (l *lastErrorTransport) Send(context.Context, []byte) error {
	return nil
}
func (l *lastErrorTransport) Receive(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (l *lastErrorTransport) MaxMessageSize() int   { return 12000 }
func (l *lastErrorTransport) BytesDelivered() int64 { return 0 }
func (l *lastErrorTransport) BytesAcked() int64     { return 0 }
func (l *lastErrorTransport) LastError() string     { return l.msg }
