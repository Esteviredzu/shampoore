package app

import (
	"context"
	"io"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

type idleBindTransport struct {
	ctl *idle.Controller
}

func (t *idleBindTransport) Start(context.Context) error             { return nil }
func (t *idleBindTransport) Stop(context.Context) error              { return nil }
func (t *idleBindTransport) Send(context.Context, []byte) error      { return nil }
func (t *idleBindTransport) Receive(context.Context) ([]byte, error) { return nil, io.EOF }

func (t *idleBindTransport) MaxMessageSize() int   { return 4096 }
func (t *idleBindTransport) BytesDelivered() int64 { return 0 }
func (t *idleBindTransport) BytesAcked() int64     { return 0 }

func (t *idleBindTransport) SetIdleController(c *idle.Controller) { t.ctl = c }

func TestRuntimeBindsPerSessionIdleController(t *testing.T) {
	tr := &idleBindTransport{}
	rt := NewRuntime(tr, nil, nil, nil)
	if rt.Idle == nil {
		t.Fatal("Runtime.Idle is nil")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := rt.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = rt.Stop(context.Background()) }()

	if tr.ctl != rt.Idle {
		t.Fatal("transport was not bound to the runtime's idle controller")
	}

	other := NewRuntime(&idleBindTransport{}, nil, nil, nil)
	if other.Idle == nil || other.Idle == rt.Idle {
		t.Fatal("runtimes share one idle controller")
	}
}
