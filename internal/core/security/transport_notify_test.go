package security

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

type notifyTransport struct {
	notified atomic.Int32
	silent   atomic.Int32
}

func (t *notifyTransport) Start(context.Context) error             { return nil }
func (t *notifyTransport) Stop(context.Context) error              { return nil }
func (t *notifyTransport) Send(context.Context, []byte) error      { return nil }
func (t *notifyTransport) Receive(context.Context) ([]byte, error) { return nil, io.EOF }

func (t *notifyTransport) MaxMessageSize() int   { return 4096 }
func (t *notifyTransport) BytesDelivered() int64 { return 0 }
func (t *notifyTransport) BytesAcked() int64     { return 0 }

func (t *notifyTransport) NotifyNetworkChanged() { t.notified.Add(1) }
func (t *notifyTransport) OnPeerSilent() bool {
	t.silent.Add(1)
	return true
}

type plainTransport struct {
	stopped atomic.Int32
}

func (t *plainTransport) Start(context.Context) error             { return nil }
func (t *plainTransport) Stop(context.Context) error              { t.stopped.Add(1); return nil }
func (t *plainTransport) Send(context.Context, []byte) error      { return nil }
func (t *plainTransport) Receive(context.Context) ([]byte, error) { return nil, io.EOF }

func (t *plainTransport) MaxMessageSize() int   { return 4096 }
func (t *plainTransport) BytesDelivered() int64 { return 0 }
func (t *plainTransport) BytesAcked() int64     { return 0 }

func TestSecureTransportForwardsNotifyNetworkChanged(t *testing.T) {
	inner := &notifyTransport{}
	wrapped, err := WrapClientTransport(inner, "secret", "", noopLogger{})
	if err != nil {
		t.Fatalf("WrapClientTransport: %v", err)
	}
	notifier, ok := wrapped.(interface{ NotifyNetworkChanged() })
	if !ok {
		t.Fatal("wrapped transport does not expose NotifyNetworkChanged")
	}
	notifier.NotifyNetworkChanged()
	if got := inner.notified.Load(); got != 1 {
		t.Fatalf("inner transport notified %d times, want 1", got)
	}
}

func TestTransportPipeForwardsNotifyNetworkChanged(t *testing.T) {
	inner := &notifyTransport{}
	pipe := &transportPipe{t: inner}
	pipe.NotifyNetworkChanged()
	if got := inner.notified.Load(); got != 1 {
		t.Fatalf("inner transport notified %d times, want 1", got)
	}
}

func TestSecureTransportForwardsOnPeerSilent(t *testing.T) {
	inner := &notifyTransport{}
	wrapped, err := WrapClientTransport(inner, "secret", "", noopLogger{})
	if err != nil {
		t.Fatalf("WrapClientTransport: %v", err)
	}
	notifier, ok := wrapped.(interface{ OnPeerSilent() bool })
	if !ok {
		t.Fatal("wrapped transport does not expose OnPeerSilent")
	}
	if !notifier.OnPeerSilent() {
		t.Fatal("OnPeerSilent did not report the notification as handled")
	}
	if got := inner.silent.Load(); got != 1 {
		t.Fatalf("inner transport peer-silent called %d times, want 1", got)
	}
}

func TestTransportPipeForwardsOnPeerSilent(t *testing.T) {
	inner := &notifyTransport{}
	pipe := &transportPipe{t: inner}
	if !pipe.OnPeerSilent() {
		t.Fatal("OnPeerSilent did not report the notification as handled")
	}
	if got := inner.silent.Load(); got != 1 {
		t.Fatalf("inner transport peer-silent called %d times, want 1", got)
	}
}

func TestSecureTransportServerTearsDownInnerOnPeerSilent(t *testing.T) {
	inner := &plainTransport{}
	wrapped, err := WrapServerTransport(inner, ServerWrapOptions{Password: "secret"}, noopLogger{})
	if err != nil {
		t.Fatalf("WrapServerTransport: %v", err)
	}
	notifier, ok := wrapped.(interface{ OnPeerSilent() bool })
	if !ok || !notifier.OnPeerSilent() {
		t.Fatal("server transport did not handle peer silence")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if inner.stopped.Load() > 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("server transport was not stopped after peer silence")
}

func TestSecureTransportClientKeepsSessionOnPeerSilent(t *testing.T) {
	inner := &plainTransport{}
	wrapped, err := WrapClientTransport(inner, "secret", "", noopLogger{})
	if err != nil {
		t.Fatalf("WrapClientTransport: %v", err)
	}
	notifier, ok := wrapped.(interface{ OnPeerSilent() bool })
	if !ok {
		t.Fatal("wrapped transport does not expose OnPeerSilent")
	}
	if notifier.OnPeerSilent() {
		t.Fatal("client transport must reconnect in place, not tear down")
	}
	time.Sleep(20 * time.Millisecond)
	if got := inner.stopped.Load(); got != 0 {
		t.Fatalf("client transport stopped %d times, want 0", got)
	}
}
