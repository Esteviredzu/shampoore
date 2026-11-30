package mediachannel

import (
	"context"
	"sync"

	"github.com/Esteviredzu/shampoore/internal/core/channel"
)

const queueSize = 1024

type Broker struct {
	mu    sync.Mutex
	pairs map[string]*pair
}

type pair struct {
	once sync.Once
	a    *Endpoint
	b    *Endpoint
}

type Endpoint struct {
	in     chan []byte
	out    chan []byte
	closed chan struct{}
	once   sync.Once
}

func NewBroker() *Broker {
	return &Broker{pairs: make(map[string]*pair)}
}

func (b *Broker) Endpoints(key string) (*Endpoint, *Endpoint) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.pairs[key]
	if !ok {
		ab := make(chan []byte, queueSize)
		ba := make(chan []byte, queueSize)
		p = &pair{
			a: &Endpoint{in: ba, out: ab, closed: make(chan struct{})},
			b: &Endpoint{in: ab, out: ba, closed: make(chan struct{})},
		}
		b.pairs[key] = p
	}
	return p.a, p.b
}

func (e *Endpoint) WriteRawVP8(data []byte) error {
	cp := append([]byte(nil), data...)
	select {
	case <-e.closed:
		return context.Canceled
	default:
	}
	select {
	case e.out <- cp:
	default:

	}
	return nil
}

func (e *Endpoint) Receive(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.closed:
		return nil, context.Canceled
	case data := <-e.in:
		return data, nil
	}
}

func (e *Endpoint) Close() error {
	e.once.Do(func() { close(e.closed) })
	return nil
}

var _ channel.MediaChannel = (*Endpoint)(nil)
