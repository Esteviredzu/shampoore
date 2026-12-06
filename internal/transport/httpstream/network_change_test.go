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
