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

func newWatchdogClient(t *testing.T, srv *httptest.Server, profile MimicProfile, idle time.Duration) *Client {
	t.Helper()
	cfg := ClientConfig{
		BaseURL:           srv.URL,
		Secret:            testSecret,
		Namespace:         testNamespace,
		UserID:            "alice",
		Logger:            testLogger{},
		AllowInsecureHTTP: true,
		MaxMessageSize:    32 << 10,
		AckInterval:       50 * time.Millisecond,
		ReadIdleTimeout:   idle,
		ReconnectDelay:    10 * time.Millisecond,
		ReconnectMax:      20 * time.Millisecond,
	}
	client, err := NewClient(profile, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client
}

func waitForCondition(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func assertNoReset(t *testing.T, client *Client, window time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), window)
	defer cancel()
	_, err := client.Receive(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Receive on an interrupted downlink = %v, want the caller's deadline (no session reset)", err)
	}
}

func TestDownlinkIdleTimeoutResumesWithoutReset(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		hits.Add(1)
		setStreamHeaders(w)
		w.WriteHeader(http.StatusOK)
		flushResponse(w)
		<-r.Context().Done()
	}))
	defer srv.Close()

	client := newWatchdogClient(t, srv, testProfile(DownlinkStream), 100*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startClient(t, client, ctx)

	assertNoReset(t, client, 700*time.Millisecond)
	waitForCondition(t, "the downlink to be re-established", 3*time.Second, func() bool {
		return hits.Load() >= 2
	})
}

func TestDownlinkHeadersTimeoutResumesWithoutReset(t *testing.T) {
	restore := requestTimeout
	requestTimeout = 150 * time.Millisecond
	restoreHeaders := downlinkHeadersTimeout
	downlinkHeadersTimeout = 150 * time.Millisecond
	t.Cleanup(func() {
		requestTimeout = restore
		downlinkHeadersTimeout = restoreHeaders
	})

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		hits.Add(1)
		<-r.Context().Done()
	}))
	defer srv.Close()

	client := newWatchdogClient(t, srv, testProfile(DownlinkStream), 5*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startClient(t, client, ctx)

	assertNoReset(t, client, 500*time.Millisecond)
	waitForCondition(t, "the download request to be retried", 3*time.Second, func() bool {
		return hits.Load() >= 2
	})
}

func TestChunkedPollSilenceResumesWithoutReset(t *testing.T) {
	restore := requestTimeout
	requestTimeout = 120 * time.Millisecond
	t.Cleanup(func() { requestTimeout = restore })

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		hits.Add(1)
		setStreamHeaders(w)
		w.WriteHeader(http.StatusOK)
		flushResponse(w)
		<-r.Context().Done()
	}))
	defer srv.Close()

	client := newWatchdogClient(t, srv, testProfile(DownlinkChunkedPoll), 100*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startClient(t, client, ctx)

	assertNoReset(t, client, 700*time.Millisecond)
	waitForCondition(t, "the poll to be retried", 3*time.Second, func() bool {
		return hits.Load() >= 2
	})
}

type cutOnceTransport struct {
	base http.RoundTripper
	cut  atomic.Bool
	gets atomic.Int32
}

func (c *cutOnceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodGet {
		c.gets.Add(1)
		if c.cut.Load() {
			return nil, errors.New("cutOnceTransport: connection reset by peer")
		}
	}
	return c.base.RoundTrip(req)
}

func TestDownlinkFailureResumesFromCursorWithoutReset(t *testing.T) {
	broker, srv, httpClient := newPairHarness(t, nil)
	exit := newPairPeer(t, srv, httpClient, RoleExit, "alice")
	waitPairReady(t, broker, 1, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cut := &cutOnceTransport{base: httpClient.Transport}
	clientHTTP := &http.Client{Transport: cut}
	client := newPairPeerWithHTTP(t, srv, clientHTTP, RoleClient, "alice")

	if err := exit.Send(ctx, []byte("before")); err != nil {
		t.Fatalf("exit send: %v", err)
	}
	first, err := receiveOne(t, client, 5*time.Second)
	if err != nil || string(first) != "before" {
		t.Fatalf("first message = %q, %v", first, err)
	}

	cut.cut.Store(true)
	if err := exit.Send(ctx, []byte("after-1")); err != nil {
		t.Fatalf("exit send while cut: %v", err)
	}

	gotDuringCut := map[string]bool{}
	outage := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(outage) {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
		msg, err := client.Receive(ctx2)
		cancel2()
		switch {
		case errors.Is(err, context.DeadlineExceeded):
		case err != nil:
			t.Fatalf("the downlink failure surfaced as an error during the outage: %v", err)
		default:
			gotDuringCut[string(msg)] = true
		}
	}

	cut.cut.Store(false)
	if err := exit.Send(ctx, []byte("after-2")); err != nil {
		t.Fatalf("exit send after recovery: %v", err)
	}
	got := map[string]bool{}
	for k := range gotDuringCut {
		got[k] = true
	}
	for len(got) < 2 {
		msg, err := receiveOne(t, client, 5*time.Second)
		if err != nil {
			t.Fatalf("receive after the downlink recovered: %v (got %v)", err, got)
		}
		got[string(msg)] = true
	}
	if !got["after-1"] || !got["after-2"] {
		t.Fatalf("messages after the cut = %v, want both", got)
	}
}

func newPairPeerWithHTTP(t *testing.T, srv *httptest.Server, httpClient *http.Client, role, user string) *Client {
	t.Helper()
	client, err := NewClient(testProfile(DownlinkStream), ClientConfig{
		BaseURL:          srv.URL,
		Secret:           testSecret,
		Namespace:        testNamespace,
		UserID:           user,
		Role:             role,
		HTTPClient:       httpClient,
		Logger:           testLogger{},
		MaxMessageSize:   32 << 10,
		AckInterval:      50 * time.Millisecond,
		ReadIdleTimeout:  5 * time.Second,
		ReconnectDelay:   10 * time.Millisecond,
		ReconnectMax:     50 * time.Millisecond,
		MaxUplinkRetries: 1,
	})
	if err != nil {
		t.Fatalf("new %s client: %v", role, err)
	}
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("start %s client: %v", role, err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Stop(stopCtx)
	})
	return client
}

func receiveOne(t *testing.T, c *Client, timeout time.Duration) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return c.Receive(ctx)
}
