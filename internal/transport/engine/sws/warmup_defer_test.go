package sws

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/netpolicy"
)

func TestWarmupDoesNotPrecedeTheStreamSession(t *testing.T) {
	var warmupHits atomic.Int32
	var wsAccepted atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) || strings.HasPrefix(r.URL.Path, "/ws") {
			up := websocket.Upgrader{}
			conn, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			wsAccepted.Add(1)
			defer conn.Close()
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
		warmupHits.Add(1)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)

	prevDelay := warmupStartDelay
	warmupStartDelay = 150 * time.Millisecond
	t.Cleanup(func() { warmupStartDelay = prevDelay })

	tr := newTestTransport(srv.URL, false)
	tr.warmupPaths = []string{"/"}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := tr.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { stopWithTimeout(t, tr) })

	deadline := time.Now().Add(3 * time.Second)
	for wsAccepted.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if wsAccepted.Load() == 0 {
		t.Fatal("the stream WebSocket was never dialled")
	}

	if hits := warmupHits.Load(); hits != 0 {
		t.Fatalf("the decoy warmup fired %d time(s) before its delay elapsed", hits)
	}
	deadline = time.Now().Add(5 * time.Second)
	for warmupHits.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if warmupHits.Load() == 0 {
		t.Fatal("the decoy warmup never ran after the session came up")
	}
}

func TestHandshakeTimeoutSkipsTheFastRetry(t *testing.T) {
	if netpolicy.HandshakeFirstRetry <= transport.FastRetryDelay {
		t.Fatalf("HandshakeFirstRetry = %s, want > the fast retry (%s)",
			netpolicy.HandshakeFirstRetry, transport.FastRetryDelay)
	}
	if got := netpolicy.HandshakeBackoff(1); got != netpolicy.HandshakeFirstRetry {
		t.Fatalf("first handshake retry = %s, want %s", got, netpolicy.HandshakeFirstRetry)
	}
	if got := netpolicy.HandshakeBackoff(2); got < netpolicy.HandshakeTimeoutBase {
		t.Fatalf("second handshake retry = %s, want >= %s", got, netpolicy.HandshakeTimeoutBase)
	}
}
