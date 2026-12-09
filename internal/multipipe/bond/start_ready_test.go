package bond

import (
	"context"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

type readyBarrierTransport struct {
	*barrierTransport
	readyGate chan struct{}
}

func newReadyBarrier(readyAfter time.Duration) *readyBarrierTransport {
	t := &readyBarrierTransport{
		barrierTransport: newBarrierTransport(nil),
		readyGate:        make(chan struct{}),
	}
	if readyAfter <= 0 {
		close(t.readyGate)
		return t
	}
	go func() {
		time.Sleep(readyAfter)
		select {
		case <-t.readyGate:
		default:
			close(t.readyGate)
		}
	}()
	return t
}

func (t *readyBarrierTransport) Ready() <-chan struct{} { return t.readyGate }

func (t *readyBarrierTransport) unblockStart() { t.barrierTransport.unblock() }

func TestBondStartWaitsForReadyTubes(t *testing.T) {
	prev := startReadyBudget
	startReadyBudget = 1500 * time.Millisecond
	t.Cleanup(func() { startReadyBudget = prev })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pending := newReadyBarrier(time.Hour)

	ready := newReadyBarrier(0)

	m, err := NewMux(
		[]transport.Transport{pending, ready},
		[]string{"pending", "ready"},
		testLogger{},
	)
	if err != nil {
		t.Fatalf("new mux: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	startErr := make(chan error, 1)
	go func() { startErr <- m.Start(ctx) }()

	pending.unblockStart()
	ready.unblockStart()

	select {
	case err := <-startErr:
		if err != nil {
			t.Fatalf("start: %v", err)
		}
	case <-time.After(startReadyBudget + 5*time.Second):
		t.Fatal("bond start blocked waiting for a tube that never becomes ready")
	}

	m.mu.Lock()
	active := append([]string(nil), m.activeNames...)
	m.mu.Unlock()

	for _, name := range active {
		if name == "pending" {
			t.Fatal("the not-yet-ready tube was chosen as the initial subflow")
		}
	}
	if len(active) == 0 {
		t.Fatal("bond started with no active subflow")
	}
}
