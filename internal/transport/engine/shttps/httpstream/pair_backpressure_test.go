package httpstream

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

type stallingTransport struct {
	base http.RoundTripper
	cut  atomic.Bool
}

func (s *stallingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodGet && s.cut.Load() {
		return nil, errors.New("stallingTransport: connection reset by peer")
	}
	return s.base.RoundTrip(req)
}

func backpressureBroker(t *testing.T, fallback http.Handler) (*PairBroker, *httptest.Server, *http.Client) {
	t.Helper()
	cfg := testServerConfig(fallback)
	cfg.DownlinkReplayBytes = 256 << 10
	broker, err := NewPairBroker(testProfile(DownlinkStream), cfg)
	if err != nil {
		t.Fatalf("new pair broker: %v", err)
	}
	front, httpClient, _, _ := newH2Server(t, broker)
	t.Cleanup(func() { _ = broker.Close() })
	return broker, front, httpClient
}

func TestPairSurvivesABackpressuredDownlink(t *testing.T) {
	restoreSend := pairSendTimeout
	restoreBudget := pairBackpressureBudget
	pairSendTimeout = 150 * time.Millisecond
	pairBackpressureBudget = 15 * time.Second
	t.Cleanup(func() {
		pairSendTimeout = restoreSend
		pairBackpressureBudget = restoreBudget
	})

	broker, srv, httpClient := backpressureBroker(t, nil)
	exitLog := &restartCountingLogger{}
	exit := newPairPeerWithLogger(t, srv, httpClient, RoleExit, "alice", exitLog)
	waitPairReady(t, broker, 1, 1)

	stall := &stallingTransport{base: httpClient.Transport}
	clientLog := &restartCountingLogger{}
	client := newPairPeerWithLogger(t, srv, &http.Client{Transport: stall}, RoleClient, "alice", clientLog)
	waitPairReady(t, broker, 1, 2)

	sendEventually(t, client, []byte("before"), 20*time.Second)
	receiveEventually(t, exit, []byte("before"), 20*time.Second)

	stall.cut.Store(true)
	const messages = 96
	burst := bytes.Repeat([]byte{0x5a}, 8<<10)
	sent := make(chan int, 1)
	go func() {
		for i := 0; i < messages; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := exit.Send(ctx, burst)
			cancel()
			if err != nil {
				sent <- i
				return
			}
		}
		sent <- messages
	}()

	time.Sleep(2 * time.Second)

	if got := broker.SessionCount(); got != 2 {
		t.Fatalf("broker holds %d sessions during backpressure, want 2", got)
	}
	if got := broker.RoomCount(); got != 1 {
		t.Fatalf("broker holds %d rooms during backpressure, want 1", got)
	}

	stall.cut.Store(false)

	deadline := time.Now().Add(40 * time.Second)
	delivered := 0
	for delivered < messages && time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		msg, err := client.Receive(ctx)
		cancel()
		if err != nil {
			if errors.Is(err, transport.ErrTransportReset) {
				t.Fatalf("the client session was reset after %d/%d messages", delivered, messages)
			}
			continue
		}
		if !bytes.Equal(msg, burst) {
			t.Fatalf("message %d has %d bytes, want %d", delivered, len(msg), len(burst))
		}
		delivered++
	}
	if delivered != messages {
		t.Fatalf("delivered %d/%d buffered messages", delivered, messages)
	}

	if got := clientLog.restartCount(); got != 0 {
		t.Fatalf("client saw %d server session restarts during backpressure", got)
	}
	if got := exitLog.restartCount(); got != 0 {
		t.Fatalf("exit saw %d session restarts during backpressure", got)
	}

	sendEventually(t, client, []byte("after"), 20*time.Second)
	receiveEventually(t, exit, []byte("after"), 20*time.Second)
}
