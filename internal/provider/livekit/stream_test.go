package livekit

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestPushIncomingStreamsMultipleMegabytes(t *testing.T) {
	const (
		pktSize = 1000
		total   = 3 << 20
		packets = total / pktSize
	)

	p := newPipe(nil, "topic", "peer")
	defer func() { _ = p.Stop(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	payload := bytes.Repeat([]byte("s"), pktSize)
	var received int64
	recvErr := make(chan error, 1)
	go func() {
		for {
			data, err := p.ReceiveMessage(ctx)
			if err != nil {
				select {
				case <-p.closed:
					recvErr <- nil
				default:
					recvErr <- err
				}
				return
			}
			if !bytes.Equal(data, payload) {
				recvErr <- errShortPayload
				return
			}
			received++
			if received >= packets {
				recvErr <- nil
				return
			}
		}
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < packets; i++ {
			p.PushIncoming(payload, "peer")
		}
	}()

	select {
	case err := <-recvErr:
		if err != nil {
			t.Fatalf("stream interrupted after %d/%d packets: %v", received, packets, err)
		}
	case <-time.After(60 * time.Second):
		t.Fatalf("stream stalled after %d/%d packets", atomic.LoadInt64(&received), packets)
	}
	<-done

	if got := atomic.LoadInt64(&received); got != packets {
		t.Fatalf("received %d/%d packets", got, packets)
	}
	if got := p.Dropped(); got != 0 {
		t.Fatalf("stream dropped %d packets", got)
	}
	select {
	case err := <-p.resetCh:
		t.Fatalf("session was reset during a plain streaming transfer: %v", err)
	default:
	}
}

func TestPushIncomingBackpressureAbsorbsBurst(t *testing.T) {
	p := newPipe(nil, "topic", "peer")
	defer func() { _ = p.Stop(context.Background()) }()

	for i := 0; i < recvQueueSize; i++ {
		p.recvCh <- []byte("x")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-p.recvCh:
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < recvQueueSize; i++ {
			p.PushIncoming([]byte("y"), "peer")
		}
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("producer stuck despite an active consumer")
	}
	if got := p.Dropped(); got != 0 {
		t.Fatalf("dropped %d packets while the consumer was draining", got)
	}
	select {
	case err := <-p.resetCh:
		t.Fatalf("session was reset during a burst: %v", err)
	default:
	}
}

var errShortPayload = errPayloadMismatch{}

type errPayloadMismatch struct{}

func (errPayloadMismatch) Error() string { return "payload mismatch" }
