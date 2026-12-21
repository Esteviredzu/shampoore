package httpstream

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type closeCountingTransport struct {
	roundTrips atomic.Int32
	closeCalls atomic.Int32
}

func (t *closeCountingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	t.roundTrips.Add(1)
	return nil, errors.New("no internet")
}

func (t *closeCountingTransport) CloseIdleConnections() { t.closeCalls.Add(1) }

func TestNotifyNetworkChangedClosesIdleAndWakesDownlink(t *testing.T) {
	tr := &closeCountingTransport{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	client := newTestClient(t, srv, &http.Client{Transport: tr}, testProfile(DownlinkChunkedPoll))

	client.cfg.ReconnectDelay = 5 * time.Second
	client.cfg.ReconnectMax = 5 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	startClient(t, client, ctx)
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer stopCancel()
		_ = client.Stop(stopCtx)
	})

	deadline := time.Now().Add(2 * time.Second)
	for tr.roundTrips.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	before := tr.roundTrips.Load()
	if before == 0 {
		t.Fatal("downlink never issued a request")
	}

	client.NotifyNetworkChanged()

	deadline = time.Now().Add(500 * time.Millisecond)
	for tr.roundTrips.Load() <= before && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if tr.roundTrips.Load() <= before {
		t.Fatalf("downlink was not woken by the network change (%d -> %d)",
			before, tr.roundTrips.Load())
	}
	if tr.closeCalls.Load() == 0 {
		t.Fatal("idle HTTP connections were not closed on a network change")
	}
}

func TestNotifyNetworkChangedIsDebounced(t *testing.T) {
	tr := &closeCountingTransport{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	client := newTestClient(t, srv, &http.Client{Transport: tr}, testProfile(DownlinkChunkedPoll))
	client.cfg.ReconnectDelay = time.Second
	client.cfg.ReconnectMax = time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	deadline := time.Now().Add(2 * time.Second)
	for tr.roundTrips.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	client.lastDataAt.Store(time.Now().Add(-time.Minute).UnixNano())
	client.lastNetChange.Store(0)

	before := tr.closeCalls.Load()
	client.NotifyNetworkChanged()
	client.NotifyNetworkChanged()
	client.NotifyNetworkChanged()

	if got := tr.closeCalls.Load() - before; got != 1 {
		t.Fatalf("idle pool closed %d times for one burst, want 1", got)
	}
}

func TestNotifyNetworkChangedKeepsBusyDownlink(t *testing.T) {
	tr := &closeCountingTransport{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(srv.Close)
	client := newTestClient(t, srv, &http.Client{Transport: tr}, testProfile(DownlinkChunkedPoll))

	var cancelled atomic.Int32
	client.setDownlinkCancel(func() { cancelled.Add(1) })

	client.lastDataAt.Store(time.Now().UnixNano())

	client.NotifyNetworkChanged()

	if cancelled.Load() != 0 {
		t.Fatal("a busy downlink was cancelled by a spurious network change")
	}
	if tr.closeCalls.Load() == 0 {
		t.Fatal("the idle pool must still be refreshed on a network change")
	}
}

func TestNotifyNetworkChangedReconnectsWhenIdle(t *testing.T) {
	tr := &closeCountingTransport{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	client := newTestClient(t, srv, &http.Client{Transport: tr}, testProfile(DownlinkChunkedPoll))
	client.cfg.ReconnectDelay = time.Second
	client.cfg.ReconnectMax = time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	deadline := time.Now().Add(2 * time.Second)
	for tr.roundTrips.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	before := tr.roundTrips.Load()

	client.lastDataAt.Store(time.Now().Add(-time.Minute).UnixNano())
	client.lastNetChange.Store(0)

	client.NotifyNetworkChanged()

	deadline = time.Now().Add(time.Second)
	for tr.roundTrips.Load() <= before && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if tr.roundTrips.Load() <= before {
		t.Fatalf("idle downlink was not reconnected (%d -> %d)", before, tr.roundTrips.Load())
	}
}
