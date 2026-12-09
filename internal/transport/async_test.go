package transport

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

type scriptedTransport struct {
	startFn func(context.Context) error
	sendFn  func(context.Context, []byte) error
	recvFn  func(context.Context) ([]byte, error)
	sends   atomic.Int32
}

func (t *scriptedTransport) Start(ctx context.Context) error {
	if t.startFn != nil {
		return t.startFn(ctx)
	}
	return nil
}
func (t *scriptedTransport) Stop(context.Context) error { return nil }
func (t *scriptedTransport) Send(ctx context.Context, data []byte) error {
	t.sends.Add(1)
	if t.sendFn != nil {
		return t.sendFn(ctx, data)
	}
	return nil
}
func (t *scriptedTransport) Receive(ctx context.Context) ([]byte, error) {
	if t.recvFn != nil {
		return t.recvFn(ctx)
	}
	return nil, io.EOF
}

func (t *scriptedTransport) MaxMessageSize() int   { return 4096 }
func (t *scriptedTransport) BytesDelivered() int64 { return 0 }
func (t *scriptedTransport) BytesAcked() int64     { return 0 }

func TestAsyncStartReturnsBeforeBootstrap(t *testing.T) {
	release := make(chan struct{})
	inner := &scriptedTransport{startFn: func(context.Context) error {
		<-release
		return nil
	}}
	tr := NewAsyncStart(inner)

	start := time.Now()
	if err := tr.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("Start blocked for %s", elapsed)
	}

	sendDone := make(chan error, 1)
	go func() { sendDone <- tr.Send(context.Background(), []byte("x")) }()
	select {
	case err := <-sendDone:
		t.Fatalf("Send returned before the bootstrap finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-sendDone:
		if err != nil {
			t.Fatalf("Send after ready: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Send did not resume after the bootstrap")
	}
	select {
	case <-tr.Ready():
	default:
		t.Fatal("Ready is not closed after a successful bootstrap")
	}
	if got := inner.sends.Load(); got != 1 {
		t.Fatalf("inner sends = %d, want 1", got)
	}
}

func TestAsyncStartSurfacesFailureAndAllowsRetry(t *testing.T) {
	var calls atomic.Int32
	inner := &scriptedTransport{startFn: func(context.Context) error {
		if calls.Add(1) == 1 {
			return errors.New("boom")
		}
		return nil
	}}
	tr := NewAsyncStart(inner)

	if err := tr.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case <-tr.Ready():
	case <-time.After(2 * time.Second):
		t.Fatal("Ready did not close after a failed bootstrap")
	}
	if err := tr.Send(context.Background(), []byte("x")); err == nil {
		t.Fatal("Send succeeded after a failed bootstrap")
	}

	if err := tr.Start(context.Background()); err != nil {
		t.Fatalf("retry Start: %v", err)
	}
	ready := tr.Ready()
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("retry did not become ready")
	}
	if err := tr.Send(context.Background(), []byte("y")); err != nil {
		t.Fatalf("Send after a successful retry: %v", err)
	}
}
