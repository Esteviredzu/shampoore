package bond

import (
	"context"
	"testing"
	"time"
)

func newIdleBondConn(ctx context.Context) *BondConn {
	return &BondConn{
		ctx:          ctx,
		maxReorder:   maxReorderChunks,
		reorder:      make(map[uint32][]byte),
		readySignal:  make(chan struct{}, 1),
		readySpace:   make(chan struct{}, 1),
		ackSignal:    make(chan struct{}, 1),
		nackSignal:   make(chan struct{}, 1),
		schedSignal:  make(chan struct{}, 1),
		tlpSignal:    make(chan struct{}, 1),
		windowSignal: make(chan struct{}, 1),
		resetSignal:  make(chan struct{}, 1),
		readCh:       make(chan []byte, 8),
		failed:       make(chan struct{}),
		readErr:      make(chan error, 1),
		closed:       make(chan struct{}),
	}
}

func fillReadyQueue(t *testing.T, bc *BondConn) {
	t.Helper()
	chunk := make([]byte, 4096)
	bc.readyMu.Lock()
	bc.readyQueue = nil
	bc.readyBytes = 0
	for maxReadyQueueBytes-bc.readyBytes >= len(chunk) {
		bc.readyQueue = append(bc.readyQueue, chunk)
		bc.readyBytes += len(chunk)
	}

	if len(bc.readyQueue) >= maxReadyChunks {
		t.Fatalf("test payload is too large: queue already hit the chunk cap (%d)", len(bc.readyQueue))
	}
	bc.readyMu.Unlock()
}

func TestReadyQueueBackpressureDoesNotFailSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bc := newIdleBondConn(ctx)
	fillReadyQueue(t, bc)

	if err := bc.terminalErr(); err != nil {
		t.Fatalf("unexpected terminal error before deliver: %v", err)
	}

	payload := make([]byte, 4096)
	done := make(chan struct{})
	go func() {
		defer close(done)
		bc.deliver(0, payload)
	}()

	select {
	case <-done:
		t.Fatal("deliver returned while the dispatch queue was full: backpressure is missing")
	case <-time.After(150 * time.Millisecond):
	}

	if err := bc.terminalErr(); err != nil {
		t.Fatalf("session failed instead of applying backpressure: %v", err)
	}
	if bc.isClosed() {
		t.Fatal("session was closed instead of applying backpressure")
	}

	for i := 0; i < 8; i++ {
		if bc.dequeueReady() == nil {
			break
		}
	}

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("deliver stayed parked after the consumer drained the queue")
	}

	if err := bc.terminalErr(); err != nil {
		t.Fatalf("session failed after backpressure: %v", err)
	}
	if got := bc.recvSeq; got != 1 {
		t.Fatalf("recvSeq = %d, want the stalled chunk to be handed to the dispatch queue", got)
	}
	if got := bc.dequeueReady(); got == nil {
		t.Fatal("the stalled chunk was dropped instead of queued")
	}
}

func TestReadyQueueBackpressureUnblocksOnClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bc := newIdleBondConn(ctx)
	fillReadyQueue(t, bc)

	done := make(chan struct{})
	go func() {
		defer close(done)
		bc.deliver(0, make([]byte, 4096))
	}()

	select {
	case <-done:
		t.Fatal("deliver did not park on a full queue")
	case <-time.After(100 * time.Millisecond):
	}

	close(bc.closed)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("deliver did not unblock after the session was closed")
	}
}

func TestReadyQueueCapIsByteBounded(t *testing.T) {
	bc := &BondConn{}

	chunk := make([]byte, 4096)
	accepted := 0
	for i := 0; i < maxReadyChunks*2; i++ {
		if !bc.enqueueReadyLocked(chunk) {
			break
		}
		accepted++
	}
	if accepted == 0 {
		t.Fatal("no chunk was accepted")
	}
	bc.readyMu.Lock()
	bytes := bc.readyBytes
	n := len(bc.readyQueue)
	bc.readyMu.Unlock()
	if bytes > maxReadyQueueBytes {
		t.Fatalf("ready queue holds %d bytes, cap is %d", bytes, maxReadyQueueBytes)
	}
	if bytes != accepted*len(chunk) {
		t.Fatalf("readyBytes = %d, want %d", bytes, accepted*len(chunk))
	}
	if n != accepted {
		t.Fatalf("queue length %d != accepted %d", n, accepted)
	}
}

func TestDequeueReadyFreesBytes(t *testing.T) {
	bc := &BondConn{}
	chunk := make([]byte, 2048)
	if !bc.enqueueReadyLocked(chunk) {
		t.Fatal("enqueue failed")
	}
	if got := bc.dequeueReady(); len(got) != len(chunk) {
		t.Fatalf("dequeued %d bytes, want %d", len(got), len(chunk))
	}
	bc.readyMu.Lock()
	bytes := bc.readyBytes
	bc.readyMu.Unlock()
	if bytes != 0 {
		t.Fatalf("readyBytes = %d after draining, want 0", bytes)
	}
}
