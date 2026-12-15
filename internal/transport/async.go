package transport

import (
	"context"
	"fmt"
	"sync"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

type Ready interface {
	Ready() <-chan struct{}
}

func WaitReady(ctx context.Context, tr Transport) error {
	r, ok := tr.(Ready)
	if !ok || r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-r.Ready():
		if e, ok := tr.(interface{ ReadyError() error }); ok {
			if err := e.ReadyError(); err != nil {
				return fmt.Errorf("transport start: %w", err)
			}
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type AsyncStart struct {
	inner Transport

	mu      sync.Mutex
	ready   chan struct{}
	err     error
	running bool
	done    bool
	stopped bool
	gen     uint64
}

func NewAsyncStart(inner Transport) *AsyncStart {
	return &AsyncStart{inner: inner, ready: make(chan struct{})}
}

func (a *AsyncStart) Start(ctx context.Context) error {
	if a == nil || a.inner == nil {
		return nil
	}
	a.mu.Lock()
	if a.running {
		a.mu.Unlock()
		return nil
	}

	if a.done && a.err == nil && !a.stopped {
		a.mu.Unlock()
		return nil
	}
	ready := a.ready
	if a.done || a.stopped {
		ready = make(chan struct{})
		a.ready = ready
		a.done = false
	}
	a.stopped = false
	a.running = true
	a.err = nil
	a.gen++
	gen := a.gen
	a.mu.Unlock()

	go func() {
		err := a.inner.Start(ctx)
		a.mu.Lock()

		if a.gen != gen {
			a.mu.Unlock()
			return
		}
		a.err = err
		a.running = false
		a.done = true
		a.mu.Unlock()
		close(ready)
	}()
	return nil
}

func (a *AsyncStart) Ready() <-chan struct{} {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ready
}

func (a *AsyncStart) ReadyError() error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.err
}

func (a *AsyncStart) LastError() string {
	if a == nil {
		return ""
	}
	a.mu.Lock()
	err := a.err
	a.mu.Unlock()
	if err != nil {
		return err.Error()
	}
	if a.inner != nil {
		if e, ok := a.inner.(interface{ LastError() string }); ok {
			return e.LastError()
		}
		if e, ok := a.inner.(interface{ LastError() error }); ok {
			if err := e.LastError(); err != nil {
				return err.Error()
			}
		}
	}
	return ""
}

func (a *AsyncStart) wait(ctx context.Context) error {
	if a == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	a.mu.Lock()
	ready := a.ready
	a.mu.Unlock()
	select {
	case <-ready:
		return a.ReadyError()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *AsyncStart) Send(ctx context.Context, data []byte) error {
	if err := a.wait(ctx); err != nil {
		return err
	}
	return a.inner.Send(ctx, data)
}

func (a *AsyncStart) Receive(ctx context.Context) ([]byte, error) {
	if err := a.wait(ctx); err != nil {
		return nil, err
	}
	return a.inner.Receive(ctx)
}

func (a *AsyncStart) Stop(ctx context.Context) error {
	if a == nil {
		return nil
	}
	a.mu.Lock()

	a.stopped = true
	a.done = false
	a.running = false
	a.gen++
	a.ready = make(chan struct{})
	a.mu.Unlock()
	return a.inner.Stop(ctx)
}

func (a *AsyncStart) MaxMessageSize() int   { return a.inner.MaxMessageSize() }
func (a *AsyncStart) BytesDelivered() int64 { return a.inner.BytesDelivered() }
func (a *AsyncStart) BytesAcked() int64     { return a.inner.BytesAcked() }

func (a *AsyncStart) Authenticated() bool {
	if v, ok := a.inner.(interface{ Authenticated() bool }); ok {
		return v.Authenticated()
	}
	return false
}

func (a *AsyncStart) Degraded() bool {
	if v, ok := a.inner.(interface{ Degraded() bool }); ok {
		return v.Degraded()
	}
	return false
}

func (a *AsyncStart) NotifyNetworkChanged() {
	if v, ok := a.inner.(interface{ NotifyNetworkChanged() }); ok {
		v.NotifyNetworkChanged()
	}
}

func (a *AsyncStart) ResetPools() {
	if a == nil {
		return
	}
	ResetPools(a.inner)
}

func (a *AsyncStart) OnPeerSilent() bool {
	if v, ok := a.inner.(interface{ OnPeerSilent() bool }); ok {
		return v.OnPeerSilent()
	}
	return false
}

func (a *AsyncStart) SetIdleController(c *idle.Controller) {
	if v, ok := a.inner.(interface{ SetIdleController(*idle.Controller) }); ok {
		v.SetIdleController(c)
	}
}

func (a *AsyncStart) WalkLayers() []Layer {
	if v, ok := a.inner.(Telemetry); ok {
		return v.WalkLayers()
	}
	return nil
}

var _ Transport = (*AsyncStart)(nil)
var _ Ready = (*AsyncStart)(nil)
var _ Telemetry = (*AsyncStart)(nil)
