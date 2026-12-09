package tunnel

import (
	"context"
	"sync"
	"testing"
	"time"
)

type countingTransport struct {
	mu     sync.Mutex
	sends  int
	bytes  int
	inCh   chan []byte
	closed chan struct{}
}

func newCountingTransport() *countingTransport {
	return &countingTransport{
		inCh:   make(chan []byte, 256),
		closed: make(chan struct{}),
	}
}

func (c *countingTransport) Start(context.Context) error { return nil }
func (c *countingTransport) Stop(context.Context) error  { return nil }
func (c *countingTransport) Send(ctx context.Context, data []byte) error {
	c.mu.Lock()
	c.sends++
	c.bytes += len(data)
	c.mu.Unlock()
	return nil
}
func (c *countingTransport) Receive(ctx context.Context) ([]byte, error) {
	select {
	case data := <-c.inCh:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.closed:
		return nil, context.Canceled
	}
}
func (c *countingTransport) MaxMessageSize() int   { return 1 << 20 }
func (c *countingTransport) BytesDelivered() int64 { return 0 }
func (c *countingTransport) BytesAcked() int64     { return 0 }

func (c *countingTransport) stats() (sends, bytes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sends, c.bytes
}

func TestWriteLoopCoalescesDataFrames(t *testing.T) {
	tr := newCountingTransport()
	m := New(tr, testLogger{}, Config{
		FlushThreshold: 64 * 1024,
		FlushInterval:  500 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	m.peerModern.Store(true)

	stream, err := m.OpenStream(ctx, nil)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()

	before, bytesBefore := tr.stats()

	const frames = 32
	payload := make([]byte, 256)
	for i := 0; i < frames; i++ {
		if _, err := stream.Write(payload); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	if err := m.flushOutbound(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	sends, bytes := tr.stats()
	dataSends := sends - before
	if dataSends > 4 {
		t.Fatalf("%d DATA frames produced %d transport writes, want coalescing (<=4)", frames, dataSends)
	}
	if dataSends == 0 {
		t.Fatal("DATA frames produced no transport writes")
	}
	if got := bytes - bytesBefore; got < frames*len(payload) {
		t.Fatalf("transport received %d bytes, want at least %d", got, frames*len(payload))
	}
}

func TestControlFramesFlushImmediately(t *testing.T) {
	tr := newCountingTransport()
	m := New(tr, testLogger{}, Config{
		FlushThreshold: 1 << 20,
		FlushInterval:  time.Hour,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	m.peerModern.Store(true)

	stream, err := m.OpenStream(ctx, nil)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()

	if _, err := stream.Write(make([]byte, 128)); err != nil {
		t.Fatalf("write: %v", err)
	}
	sendsBefore, _ := tr.stats()

	if err := m.enqueueFrame(ctx, &TunnelFrame{Type: FramePing}); err != nil {
		t.Fatalf("enqueue control: %v", err)
	}
	if err := m.flushOutbound(ctx); err != nil {
		t.Fatalf("flush control: %v", err)
	}

	if sends, _ := tr.stats(); sends <= sendsBefore {
		t.Fatal("control frame did not flush immediately; it is stuck behind DATA")
	}
}
