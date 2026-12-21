package httpstream

import (
	"context"
	"net/http"
	"sync"
)

type dialGate struct {
	mu       sync.Mutex
	warm     bool
	leading  bool
	ready    chan struct{}
	leaders  int
	followed int
}

func newDialGate() *dialGate {
	return &dialGate{ready: make(chan struct{})}
}

func (g *dialGate) enter(ctx context.Context) (leader bool, err error) {
	for {
		g.mu.Lock()
		if g.warm {
			g.mu.Unlock()
			return false, nil
		}
		if !g.leading {
			g.leading = true
			g.leaders++
			g.mu.Unlock()
			return true, nil
		}
		wait := g.ready
		g.followed++
		g.mu.Unlock()

		select {
		case <-wait:

			continue
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

func (g *dialGate) done(err error) {
	g.mu.Lock()
	if !g.leading {
		g.mu.Unlock()
		return
	}
	g.leading = false
	if err == nil {
		g.warm = true
	}
	close(g.ready)
	g.ready = make(chan struct{})
	g.mu.Unlock()
}

func (g *dialGate) reset() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.warm = false
	g.mu.Unlock()
}

func (g *dialGate) isWarm() bool {
	if g == nil {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.warm
}

func (g *dialGate) stats() (leaders, followed int) {
	if g == nil {
		return 0, 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.leaders, g.followed
}

type coldRoundTripper struct {
	base http.RoundTripper
	gate *dialGate
}

func (t *coldRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	leader, err := t.gate.enter(req.Context())
	if err != nil {
		return nil, err
	}
	resp, roundTripErr := t.base.RoundTrip(req)
	if leader {

		t.gate.done(roundTripErr)
	}
	return resp, roundTripErr
}

func (t *coldRoundTripper) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func (t *coldRoundTripper) Unwrap() http.RoundTripper { return t.base }

func withDialGate(client *http.Client, gate *dialGate) *http.Client {
	if client == nil || gate == nil {
		return client
	}
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	out := *client
	out.Transport = &coldRoundTripper{base: base, gate: gate}
	return &out
}
