package httpstream

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type connCountingServer struct {
	srv   *httptest.Server
	conns atomic.Int32
	h2    atomic.Int32
}

func newConnCountingServer(t *testing.T, handler http.Handler) *connCountingServer {
	t.Helper()
	c := &connCountingServer{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 {
			c.h2.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	srv.EnableHTTP2 = true
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			c.conns.Add(1)
		}
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	c.srv = srv
	return c
}

func (c *connCountingServer) count() int32 { return c.conns.Load() }

func coldStartProfile() MimicProfile {
	profile := mediaProfile()
	profile.UplinkPipelining = true
	profile.MaxUplinkInflight = 4
	profile.UplinkBatchWindow = 2 * time.Millisecond
	profile.DecoyRequests = []DecoySpec{
		{
			Method:      http.MethodGet,
			Paths:       []string{"/Users/{user}/Items/{item}"},
			Once:        true,
			Delay:       10 * time.Millisecond,
			IntervalMin: 10 * time.Millisecond,
		},
		{
			Method:      http.MethodGet,
			Paths:       []string{"/Users/{user}/Items/{item}/Intros"},
			Once:        true,
			Delay:       20 * time.Millisecond,
			IntervalMin: 20 * time.Millisecond,
		},
		{
			Method:      http.MethodGet,
			Paths:       []string{"/System/Endpoint"},
			Once:        true,
			Delay:       30 * time.Millisecond,
			IntervalMin: 30 * time.Millisecond,
		},
		{
			Method:       http.MethodPost,
			Paths:        []string{"/Items/{item}/PlaybackInfo"},
			ContentType:  "application/json",
			BodyTemplate: `{"MediaSourceId":"{item}"}`,
			Once:         true,
			Delay:        40 * time.Millisecond,
			IntervalMin:  40 * time.Millisecond,
		},
	}
	return profile.Normalize()
}

type slowExit struct {
	next http.Handler

	slowFor time.Duration
	first   atomic.Bool
}

func (s *slowExit) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	isDownlink := strings.HasPrefix(r.URL.Path, "/Videos/")
	if isDownlink && s.first.CompareAndSwap(false, true) {
		time.Sleep(s.slowFor)
	}
	if !isDownlink {
		time.Sleep(15 * time.Millisecond)
	}
	s.next.ServeHTTP(w, r)
}

func newColdStartClientFor(t *testing.T, profile MimicProfile, srv *httptest.Server) *Client {
	t.Helper()
	client, err := NewClient(profile, ClientConfig{
		BaseURL:          srv.URL,
		Secret:           testSecret,
		Namespace:        testNamespace,
		UserID:           "alice",
		ExitNodeID:       "42",
		HTTPClient:       srv.Client(),
		Logger:           testLogger{},
		MaxMessageSize:   4 << 10,
		AckInterval:      50 * time.Millisecond,
		ReadIdleTimeout:  5 * time.Second,
		ReconnectDelay:   10 * time.Millisecond,
		ReconnectMax:     50 * time.Millisecond,
		MaxUplinkRetries: 1,
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client
}

func TestColdStartUsesOneTLSConnection(t *testing.T) {
	profile := coldStartProfile()
	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	t.Cleanup(func() { _ = handler.Close() })

	srv := newConnCountingServer(t, &slowExit{next: handler, slowFor: 350 * time.Millisecond})
	client := newColdStartClientFor(t, profile, srv.srv)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = client.Send(ctx, []byte("progress"))
		}()
	}

	waitUntil(t, 5*time.Second, "the session to start moving data", func() bool {
		return srv.conns.Load() > 0 && srv.h2.Load() > 0
	})
	wg.Wait()

	time.Sleep(300 * time.Millisecond)

	if got := srv.count(); got != 1 {
		t.Fatalf("cold start opened %d TLS connections, want exactly 1", got)
	}
	if got := srv.h2.Load(); got == 0 {
		t.Fatal("no request was served over HTTP/2")
	}
}

func simulateNetworkChange(t *testing.T, client *Client, srv *connCountingServer) {
	t.Helper()
	srv.srv.CloseClientConnections()

	client.lastDataAt.Store(0)
	client.lastNetChange.Store(0)
	client.NotifyNetworkChanged()
}

func TestNetworkChangeReusesOneTLSConnection(t *testing.T) {
	profile := coldStartProfile()
	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	t.Cleanup(func() { _ = handler.Close() })

	srv := newConnCountingServer(t, &slowExit{next: handler, slowFor: 350 * time.Millisecond})
	client := newColdStartClientFor(t, profile, srv.srv)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	waitUntil(t, 5*time.Second, "the first connection", func() bool { return srv.count() >= 1 })
	time.Sleep(300 * time.Millisecond)
	if got := srv.count(); got != 1 {
		t.Fatalf("cold start opened %d connections, want exactly 1", got)
	}

	simulateNetworkChange(t, client, srv)

	waitUntil(t, 8*time.Second, "a replacement connection", func() bool {
		return srv.count() >= 2
	})

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = client.Send(ctx, []byte("progress"))
		}()
	}
	wg.Wait()
	time.Sleep(400 * time.Millisecond)

	if got := srv.count(); got != 2 {
		t.Fatalf("the network change opened %d connections in total, want 2 (one per network)", got)
	}
}

func TestDialGateElectsExactlyOneLeader(t *testing.T) {
	gate := newDialGate()
	if gate.isWarm() {
		t.Fatal("a fresh gate reported warm")
	}

	leader, err := gate.enter(context.Background())
	if err != nil || !leader {
		t.Fatalf("first enter = (%v, %v), want the leader", leader, err)
	}

	const followers = 5
	var wg sync.WaitGroup
	var entered atomic.Int32
	for i := 0; i < followers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			isLeader, enterErr := gate.enter(context.Background())
			if enterErr != nil {
				t.Errorf("follower enter: %v", enterErr)
				return
			}
			if isLeader {
				t.Error("a follower was elected while a leader was in flight")
			}
			entered.Add(1)
		}()
	}

	time.Sleep(50 * time.Millisecond)
	if got := entered.Load(); got != 0 {
		t.Fatalf("%d followers proceeded before the connection was proven", got)
	}
	if leaders, followed := gate.stats(); leaders != 1 || followed != followers {
		t.Fatalf("stats = (%d leaders, %d followers), want (1, %d)", leaders, followed, followers)
	}

	gate.done(nil)
	wg.Wait()
	if !gate.isWarm() {
		t.Fatal("a successful leader did not warm the gate")
	}
	if got := entered.Load(); got != followers {
		t.Fatalf("%d/%d followers released after the connection warmed", got, followers)
	}
}

func TestDialGateFailureKeepsTheGateCold(t *testing.T) {
	gate := newDialGate()
	leader, err := gate.enter(context.Background())
	if err != nil || !leader {
		t.Fatalf("first enter = (%v, %v)", leader, err)
	}

	next := make(chan bool, 1)
	go func() {
		isLeader, _ := gate.enter(context.Background())
		next <- isLeader
	}()
	time.Sleep(30 * time.Millisecond)

	gate.done(errors.New("tls handshake failed"))
	if gate.isWarm() {
		t.Fatal("a failed leader warmed the gate")
	}
	select {
	case isLeader := <-next:
		if !isLeader {
			t.Fatal("no waiter took over after the leader failed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the waiter was never released after the leader failed")
	}
}

func TestDialGateResetRecoldsTheGate(t *testing.T) {
	gate := newDialGate()
	if leader, _ := gate.enter(context.Background()); !leader {
		t.Fatal("first enter was not the leader")
	}
	gate.done(nil)
	if !gate.isWarm() {
		t.Fatal("the gate did not warm")
	}

	gate.reset()
	if gate.isWarm() {
		t.Fatal("reset left the gate warm")
	}
	if leader, _ := gate.enter(context.Background()); !leader {
		t.Fatal("the first caller after a reset must lead")
	}
}

func TestDialGateHonoursContextCancellation(t *testing.T) {
	gate := newDialGate()
	if leader, _ := gate.enter(context.Background()); !leader {
		t.Fatal("first enter was not the leader")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := gate.enter(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled enter error = %v, want context.Canceled", err)
	}
	gate.done(nil)
}

func TestNetworkChangeDoesNotReplayStartupDecoys(t *testing.T) {
	profile := coldStartProfile()
	var startup atomic.Int32
	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	t.Cleanup(func() { _ = handler.Close() })

	counted := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/Users/") || r.URL.Path == "/System/Endpoint" {
			startup.Add(1)
		}
		handler.ServeHTTP(w, r)
	})
	srv := newConnCountingServer(t, counted)
	client := newColdStartClientFor(t, profile, srv.srv)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	waitUntil(t, 5*time.Second, "the startup decoys", func() bool {
		return startup.Load() >= 3
	})
	time.Sleep(300 * time.Millisecond)
	afterStart := startup.Load()
	if afterStart < 3 {
		t.Fatalf("bootstrap requests = %d, want at least 3", afterStart)
	}

	simulateNetworkChange(t, client, srv)
	waitUntil(t, 8*time.Second, "the replacement connection", func() bool {
		return srv.count() >= 2
	})
	time.Sleep(400 * time.Millisecond)

	if got := startup.Load(); got != afterStart {
		t.Fatalf("the network change replayed the startup burst: %d -> %d bootstrap requests", afterStart, got)
	}
}
