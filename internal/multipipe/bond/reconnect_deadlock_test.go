package bond

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

type blockedDataTube struct {
	name string

	reset atomic.Bool
	once  sync.Once

	mu      sync.Mutex
	release chan struct{}

	dataSent    atomic.Int64
	controlSent atomic.Int64
}

func newBlockedDataTube(name string) *blockedDataTube {
	return &blockedDataTube{name: name, release: make(chan struct{})}
}

func (t *blockedDataTube) dropData() {
	t.reset.Store(true)
	t.once.Do(func() {
		t.mu.Lock()
		close(t.release)
		t.mu.Unlock()
	})
}

func (t *blockedDataTube) Send(ctx context.Context, data []byte) error {
	frame, err := decodeFrame(data)
	if err != nil || frame.isControl() {
		t.controlSent.Add(int64(len(data)))
		return nil
	}
	t.dataSent.Add(int64(len(data)))
	if t.reset.Load() {
		return fmt.Errorf("%w: blocked data tube", transport.ErrTransportReset)
	}
	t.mu.Lock()
	release := t.release
	t.mu.Unlock()
	select {
	case <-release:
		return fmt.Errorf("%w: blocked data tube", transport.ErrTransportReset)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t *blockedDataTube) Receive(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (t *blockedDataTube) MaxMessageSize() int { return 12000 }

func fullQueues(bc *BondConn) bool {
	for _, snap := range bc.sched.Snapshot() {
		if snap.QueueCap > 0 && snap.QueueLen >= snap.QueueCap {
			return true
		}
	}
	return false
}

func newBlockedDataBond(ctx context.Context, logger *captureLogger, opts connOptions) (*BondConn, []*blockedDataTube) {
	names := []string{"0-raw_ws", "1-jellyfin", "2-livekit_datachannel"}
	tubes := make([]*blockedDataTube, len(names))
	like := make([]tubeLike, len(names))
	for i, name := range names {
		tubes[i] = newBlockedDataTube(name)
		like[i] = tubes[i]
	}
	return newBondConn(ctx, names, like, logger, opts), tubes
}

func assertNoEnqueueTimeout(t *testing.T, logger *captureLogger) {
	t.Helper()
	if msg, found := logger.contains("enqueue timeout (all queues full)"); found {
		t.Fatalf("bond hit the enqueue timeout deadlock: %s\n%s", msg, logger.dump())
	}
}

func TestBondSendBudgetUnsticksFullQueuesWhenPingsSucceed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	logger := &captureLogger{}
	bc, _ := newBlockedDataBond(ctx, logger, connOptions{
		maxReorder:     64,
		gapTimeout:     5 * time.Second,
		enqueueTimeout: 2 * time.Second,
		noTubeGrace:    300 * time.Millisecond,
		sendBudget:     300 * time.Millisecond,
		probeHold:      0,
	})
	defer func() { _ = bc.Close() }()

	writeErr := make(chan error, 1)
	go func() {
		payload := bytes.Repeat([]byte("x"), 1200)
		for {
			if ctx.Err() != nil {
				return
			}
			if _, err := bc.WriteContext(ctx, payload); err != nil {
				writeErr <- err
				return
			}
		}
	}()

	waitFor(t, 3*time.Second, "subflow queues filled to q=64/64", func() bool {
		return fullQueues(bc)
	})

	select {
	case err := <-writeErr:
		if err == nil {
			t.Fatal("write reported success while every data frame was black-holed")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("write never returned: send workers are wedged\n%s", logger.dump())
	}

	assertNoEnqueueTimeout(t, logger)
	if bc.terminalErr() == nil {
		t.Fatal("bond session is neither sending nor failed: the send budget did not fire")
	}
	if _, found := logger.contains("lost: no subflow could send it"); !found {
		t.Fatalf("bounded send budget was not applied:\n%s", logger.dump())
	}
}

func TestBondPeerReconnectClearsFullQueuesAndResumesAtSeqZero(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	logger := &captureLogger{}
	bc, tubes := newBlockedDataBond(ctx, logger, connOptions{
		maxReorder:     64,
		gapTimeout:     10 * time.Second,
		enqueueTimeout: 2 * time.Second,
		noTubeGrace:    20 * time.Second,
		sendBudget:     20 * time.Second,
		probeHold:      0,
	})
	defer func() { _ = bc.Close() }()

	fillCtx, stopFill := context.WithCancel(ctx)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		payload := bytes.Repeat([]byte("y"), 1200)
		for {
			if fillCtx.Err() != nil {
				return
			}
			if _, err := bc.WriteContext(fillCtx, payload); err != nil {
				return
			}
		}
	}()

	waitFor(t, 3*time.Second, "subflow queues filled to q=64/64", func() bool {
		return fullQueues(bc)
	})
	stopFill()
	select {
	case <-writerDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("queue-filling writer did not stop\n%s", logger.dump())
	}

	for _, tube := range tubes {
		tube.dropData()
	}

	bc.resetForNewPeerSession("reconnect test")

	for _, snap := range bc.sched.Snapshot() {
		if snap.QueueLen != 0 {
			t.Fatalf("subflow %s kept %d/%d stale queued chunks", snap.Name, snap.QueueLen, snap.QueueCap)
		}
		if snap.QueuedBytes != 0 {
			t.Fatalf("subflow %s kept queuedBytes=%d", snap.Name, snap.QueuedBytes)
		}
		if snap.Dead {
			t.Fatalf("subflow %s is still DEAD after the peer reconnect", snap.Name)
		}
		if snap.BandwidthBps != 0 {
			t.Fatalf("subflow %s kept a stale bandwidth sample: %d B/s", snap.Name, snap.BandwidthBps)
		}
	}
	bc.sentMu.Lock()
	sendSeq := bc.sendSeq
	unacked := len(bc.unacked)
	sentBytes := bc.sentBytes
	bc.sentMu.Unlock()
	if unacked != 0 || sentBytes != 0 || sendSeq != 0 {
		t.Fatalf("stale send state survived the reconnect: seq=%d unacked=%d bytes=%d",
			sendSeq, unacked, sentBytes)
	}

	healthyClient := make([]*memEnd, len(tubes))
	healthyServer := make([]*memEnd, len(tubes))
	for i := range tubes {
		healthyClient[i], healthyServer[i] = newMemPair()
	}
	receiver := NewBondConn(ctx, []string{"0-raw_ws", "1-jellyfin", "2-livekit_datachannel"},
		[]tubeLike{healthyServer[0], healthyServer[1], healthyServer[2]}, testLogger{})
	defer func() { _ = receiver.Close() }()

	for i, tube := range tubes {
		if !bc.swapTube(tube.name, healthyClient[i]) {
			t.Fatalf("subflow %s did not accept the reconnected transport", tube.name)
		}
	}

	waitFor(t, 5*time.Second, "sender learned the fresh peer session", func() bool {
		bc.mu.Lock()
		defer bc.mu.Unlock()
		return bc.remoteSessionSet
	})

	payload := bytes.Repeat([]byte("fresh-session-"), 10000)
	if _, err := bc.WriteContext(ctx, payload); err != nil {
		t.Fatalf("write after reconnect: %v\n%s", err, logger.dump())
	}
	got := make([]byte, len(payload))
	readCtx, readCancel := context.WithTimeout(ctx, 10*time.Second)
	defer readCancel()
	if _, err := io.ReadFull(&ctxReader{ctx: readCtx, bc: receiver}, got); err != nil {
		t.Fatalf("read after reconnect (%d bytes): %v\n%s", len(payload), err, logger.dump())
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("fresh session received stale tail data from the previous connection")
	}
	if err := bc.terminalErr(); err != nil {
		t.Fatalf("bond session died after the reconnect: %v", err)
	}
	assertNoEnqueueTimeout(t, logger)
}

func TestBondPeerSessionChangeDrainsQueues(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	logger := &captureLogger{}
	bc, _ := newBlockedDataBond(ctx, logger, connOptions{
		maxReorder:     64,
		gapTimeout:     10 * time.Second,
		enqueueTimeout: 2 * time.Second,
		noTubeGrace:    20 * time.Second,
		sendBudget:     20 * time.Second,
		probeHold:      0,
	})
	defer func() { _ = bc.Close() }()

	const firstSession = 0x1111
	if !bc.noteRemoteSession(firstSession) {
		t.Fatal("initial peer session was rejected")
	}

	fillCtx, stopFill := context.WithCancel(ctx)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		payload := bytes.Repeat([]byte("z"), 1200)
		for {
			if fillCtx.Err() != nil {
				return
			}
			if _, err := bc.WriteContext(fillCtx, payload); err != nil {
				return
			}
		}
	}()
	waitFor(t, 3*time.Second, "subflow queues filled to q=64/64", func() bool {
		return fullQueues(bc)
	})
	stopFill()
	select {
	case <-writerDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("queue-filling writer did not stop\n%s", logger.dump())
	}

	if bc.unackedCount() == 0 {
		t.Fatalf("expected a non-empty unacked window before the session change\n%s", logger.dump())
	}
	next := uint32(firstSession + 1)
	if !bc.noteRemoteSession(next) {
		t.Fatal("a new peer session was rejected as retired")
	}
	if !queuesCleared(bc) {
		t.Fatalf("queues were not drained on the peer session change\n%s", logger.dump())
	}
	if got := bc.unackedCount(); got != 0 {
		t.Fatalf("unacked window kept %d entries across the peer session change", got)
	}
	if _, found := logger.contains("new peer session"); !found {
		t.Fatalf("session reset was not logged:\n%s", logger.dump())
	}
	assertNoEnqueueTimeout(t, logger)
}

func queuesCleared(bc *BondConn) bool {
	for _, snap := range bc.sched.Snapshot() {
		if snap.QueueLen != 0 || snap.QueuedBytes != 0 {
			return false
		}
	}
	return true
}
