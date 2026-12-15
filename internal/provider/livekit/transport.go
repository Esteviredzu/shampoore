package livekit

import (
	"context"
	"sync/atomic"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

type pipeTransport struct {
	pipe transport.Pipe

	bytesSent      atomic.Int64
	bytesDelivered atomic.Int64
}

func NewTransport(p transport.Pipe) transport.Transport {
	return &pipeTransport{pipe: p}
}

func (t *pipeTransport) Start(ctx context.Context) error {

	return t.pipe.Start(ctx)
}
func (t *pipeTransport) Stop(ctx context.Context) error { return t.pipe.Stop(ctx) }

func (t *pipeTransport) Send(ctx context.Context, data []byte) error {
	if err := t.pipe.SendMessage(ctx, data, ""); err != nil {
		return err
	}
	t.bytesSent.Add(int64(len(data)))
	return nil
}

func (t *pipeTransport) Receive(ctx context.Context) ([]byte, error) {
	data, err := t.pipe.ReceiveMessage(ctx)
	if err == nil {
		t.bytesDelivered.Add(int64(len(data)))
	}
	return data, err
}

func (t *pipeTransport) MaxMessageSize() int   { return t.pipe.MaxMessageSize() }
func (t *pipeTransport) BytesDelivered() int64 { return t.bytesDelivered.Load() }
func (t *pipeTransport) BytesAcked() int64     { return t.bytesSent.Load() }

func (t *pipeTransport) Authenticated() bool {
	if a, ok := t.pipe.(interface{ Authenticated() bool }); ok {
		return a.Authenticated()
	}
	return false
}

func (t *pipeTransport) WalkLayers() []transport.Layer {
	if tw, ok := t.pipe.(transport.Telemetry); ok {
		return tw.WalkLayers()
	}
	return nil
}

func (t *pipeTransport) SelfHealing() bool { return true }

func (t *pipeTransport) NotifyNetworkChanged() {
	if n, ok := t.pipe.(interface{ NotifyNetworkChanged() }); ok {
		n.NotifyNetworkChanged()
	}
}

func (t *pipeTransport) ResetPools() {
	if t == nil || t.pipe == nil {
		return
	}
	if r, ok := t.pipe.(transport.PoolResetter); ok {
		r.ResetPools()
	}
}

func (t *pipeTransport) Ready() <-chan struct{} {
	if r, ok := t.pipe.(interface{ Ready() <-chan struct{} }); ok {
		if ch := r.Ready(); ch != nil {
			return ch
		}
	}
	ch := make(chan struct{})
	close(ch)
	return ch
}

func (t *pipeTransport) LastError() string {
	if t == nil || t.pipe == nil {
		return ""
	}
	if e, ok := t.pipe.(interface{ LastError() string }); ok {
		return e.LastError()
	}
	return ""
}

var _ transport.Transport = (*pipeTransport)(nil)
var _ transport.Telemetry = (*pipeTransport)(nil)
