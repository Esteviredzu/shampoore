package security

import (
	"context"
	"errors"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type transportPipe struct {
	t transport.Transport
}

func (p *transportPipe) Start(ctx context.Context) error { return p.t.Start(ctx) }
func (p *transportPipe) Stop(ctx context.Context) error  { return p.t.Stop(ctx) }

func (p *transportPipe) SendMessage(ctx context.Context, data []byte, _ string) error {
	return p.t.Send(ctx, data)
}

func (p *transportPipe) ReceiveMessage(ctx context.Context) ([]byte, error) {
	return p.t.Receive(ctx)
}

func (p *transportPipe) DeleteMessage(context.Context, string) error { return nil }
func (p *transportPipe) SessionID() string                           { return "" }
func (p *transportPipe) MaxMessageSize() int                         { return p.t.MaxMessageSize() }

func (p *transportPipe) WalkLayers() []transport.Layer {
	if tw, ok := p.t.(transport.Telemetry); ok {
		return tw.WalkLayers()
	}
	return nil
}

func (p *transportPipe) NotifyNetworkChanged() {
	if n, ok := p.t.(interface{ NotifyNetworkChanged() }); ok {
		n.NotifyNetworkChanged()
	}
}

func (p *transportPipe) ResetPools() {
	transport.ResetPools(p.t)
}

func (p *transportPipe) OnPeerSilent() bool {
	if n, ok := p.t.(interface{ OnPeerSilent() bool }); ok {
		return n.OnPeerSilent()
	}
	return false
}

func (p *transportPipe) SetIdleController(c *idle.Controller) {
	if n, ok := p.t.(interface{ SetIdleController(*idle.Controller) }); ok {
		n.SetIdleController(c)
	}
}

func (p *transportPipe) LastError() string {
	if p == nil || p.t == nil {
		return ""
	}
	if e, ok := p.t.(interface{ LastError() string }); ok {
		return e.LastError()
	}
	if e, ok := p.t.(interface{ LastError() error }); ok {
		if err := e.LastError(); err != nil {
			return err.Error()
		}
	}
	return ""
}

type secureTransport struct {
	pipe   transport.Pipe
	inner  transport.Transport
	server bool
}

func (t *secureTransport) Start(ctx context.Context) error { return t.pipe.Start(ctx) }
func (t *secureTransport) Stop(ctx context.Context) error  { return t.pipe.Stop(ctx) }

func (t *secureTransport) Send(ctx context.Context, data []byte) error {
	return t.pipe.SendMessage(ctx, data, "")
}

func (t *secureTransport) Receive(ctx context.Context) ([]byte, error) {
	return t.pipe.ReceiveMessage(ctx)
}

func (t *secureTransport) MaxMessageSize() int   { return t.pipe.MaxMessageSize() }
func (t *secureTransport) BytesDelivered() int64 { return t.inner.BytesDelivered() }
func (t *secureTransport) BytesAcked() int64     { return t.inner.BytesAcked() }

func (t *secureTransport) Authenticated() bool { return true }

func (t *secureTransport) Degraded() bool {
	if d, ok := t.inner.(interface{ Degraded() bool }); ok {
		return d.Degraded()
	}
	if d, ok := t.pipe.(interface{ Degraded() bool }); ok {
		return d.Degraded()
	}
	return false
}

func (t *secureTransport) WalkLayers() []transport.Layer {
	if tw, ok := t.pipe.(transport.Telemetry); ok {
		return tw.WalkLayers()
	}
	return nil
}

func (t *secureTransport) NotifyNetworkChanged() {
	if n, ok := t.inner.(interface{ NotifyNetworkChanged() }); ok {
		n.NotifyNetworkChanged()
		return
	}
	if n, ok := t.pipe.(interface{ NotifyNetworkChanged() }); ok {
		n.NotifyNetworkChanged()
	}
}

func (t *secureTransport) ResetPools() {
	transport.ResetPools(t.inner)
}

func (t *secureTransport) Ready() <-chan struct{} {
	if r, ok := t.inner.(interface{ Ready() <-chan struct{} }); ok {
		if ch := r.Ready(); ch != nil {
			return ch
		}
	}
	return readyOf(t.pipe)
}

func (t *secureTransport) LastError() string {
	if t == nil {
		return ""
	}
	if e, ok := t.inner.(interface{ LastError() string }); ok {
		if msg := e.LastError(); msg != "" {
			return msg
		}
	}
	if e, ok := t.pipe.(interface{ LastError() string }); ok {
		return e.LastError()
	}
	return ""
}

func (t *secureTransport) OnPeerSilent() bool {
	if n, ok := t.inner.(interface{ OnPeerSilent() bool }); ok {
		if n.OnPeerSilent() {
			return true
		}
	}

	if t.server {
		if t.inner != nil {
			go func() { _ = t.inner.Stop(context.Background()) }()
			return true
		}
	}
	if n, ok := t.pipe.(interface{ OnPeerSilent() bool }); ok {
		return n.OnPeerSilent()
	}
	return false
}

func (t *secureTransport) SetIdleController(c *idle.Controller) {
	if n, ok := t.inner.(interface{ SetIdleController(*idle.Controller) }); ok {
		n.SetIdleController(c)
		return
	}
	if n, ok := t.pipe.(interface{ SetIdleController(*idle.Controller) }); ok {
		n.SetIdleController(c)
	}
}

func WrapTransport(inner transport.Transport, password, role string, logger logging.ContextLogger) (transport.Transport, error) {
	return WrapTransportWithIdentity(inner, password, role, logger, PipeIdentity{})
}

func WrapTransportWithIdentity(inner transport.Transport, password, role string, logger logging.ContextLogger, identity PipeIdentity) (transport.Transport, error) {
	if inner == nil {
		return nil, errors.New("secure-pipe: inner transport is nil")
	}
	if password == "" {
		warnUnencrypted(logger, "transport")
		return inner, nil
	}
	pipe, err := NewSecurePipeWithIdentity(&transportPipe{t: inner}, password, role, logger, identity)
	if err != nil {
		return nil, err
	}
	return &secureTransport{pipe: pipe, inner: inner, server: role == RoleServer}, nil
}

func IsAuthenticated(tr transport.Transport) bool {
	a, ok := tr.(interface{ Authenticated() bool })
	return ok && a.Authenticated()
}

func EnsureSecureTransport(inner transport.Transport, password, role string, logger logging.ContextLogger) (transport.Transport, error) {
	if inner == nil || IsAuthenticated(inner) {
		return inner, nil
	}
	if password == "" {
		warnUnencrypted(logger, "transport")
		return inner, nil
	}
	return WrapTransport(inner, password, role, logger)
}

var _ transport.Transport = (*secureTransport)(nil)
var _ transport.Telemetry = (*secureTransport)(nil)
var _ transport.Pipe = (*transportPipe)(nil)
