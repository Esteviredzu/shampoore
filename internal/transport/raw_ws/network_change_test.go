package raw_ws

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

func TestNetworkChangeWakesReconnectBackoff(t *testing.T) {
	var accepted atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		accepted.Add(1)

		_ = conn.Close()
	}))
	t.Cleanup(server.Close)

	tr := newTestTransport(server.URL, false)
	tr.reconnectDelay = 5 * time.Second
	cancel := startTransport(t, tr)
	defer cancel()
	defer stopWithTimeout(t, tr)

	deadline := time.Now().Add(2 * time.Second)
	for accepted.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if accepted.Load() == 0 {
		t.Fatal("transport never connected")
	}

	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	tr.NotifyNetworkChanged()

	deadline = time.Now().Add(1 * time.Second)
	for accepted.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if accepted.Load() < 2 {
		t.Fatalf("reconnect was not woken by the network change (accepted=%d)", accepted.Load())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("woken reconnect took %s", elapsed)
	}
}

func TestPingWaitFollowsIdleState(t *testing.T) {
	ctl := idle.New()
	idle.Install(ctl)
	t.Cleanup(func() { idle.Uninstall(ctl) })

	tr := newTestTransport("ws://127.0.0.1:1", false)
	active := tr.pingWait()

	ctl.SetScreenOff(true)
	deep := tr.pingWait()
	if deep <= active {
		t.Fatalf("deep-idle ping wait = %s, want more than active %s", deep, active)
	}

	ctl.SetScreenOff(false)
	ctl.Poke()
	if got := tr.pingWait(); got != active {
		t.Fatalf("active ping wait after wake = %s, want %s", got, active)
	}
}

func TestNetworkChangeIsDebounced(t *testing.T) {
	var accepted atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		if _, err := up.Upgrade(w, r, nil); err != nil {
			return
		}
		accepted.Add(1)
	}))
	t.Cleanup(server.Close)

	tr := newTestTransport(server.URL, false)
	tr.reconnectDelay = 5 * time.Millisecond
	cancel := startTransport(t, tr)
	defer cancel()
	defer stopWithTimeout(t, tr)

	waitActiveSession(t, tr)

	tr.NotifyNetworkChanged()
	tr.NotifyNetworkChanged()
	tr.NotifyNetworkChanged()

	deadline := time.Now().Add(2 * time.Second)
	for accepted.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	time.Sleep(200 * time.Millisecond)
	if got := accepted.Load(); got != 2 {
		t.Fatalf("burst caused %d connections, want 2 (one initial + one reconnect)", got)
	}
}

func TestNetworkChangeKeepsBusySession(t *testing.T) {
	var accepted atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		if _, err := up.Upgrade(w, r, nil); err != nil {
			return
		}
		accepted.Add(1)
	}))
	t.Cleanup(server.Close)

	tr := newTestTransport(server.URL, false)
	tr.reconnectDelay = 5 * time.Second
	cancel := startTransport(t, tr)
	defer cancel()
	defer stopWithTimeout(t, tr)

	session := waitActiveSession(t, tr)

	tr.lastDataAt.Store(time.Now().UnixNano())

	tr.NotifyNetworkChanged()

	select {
	case <-session.done:
		t.Fatal("a busy session was dropped by a spurious network change")
	default:
	}
}

func TestNetworkChangeDropsIdleSession(t *testing.T) {
	var accepted atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		if _, err := up.Upgrade(w, r, nil); err != nil {
			return
		}
		accepted.Add(1)
	}))
	t.Cleanup(server.Close)

	tr := newTestTransport(server.URL, false)
	tr.reconnectDelay = 5 * time.Second
	cancel := startTransport(t, tr)
	defer cancel()
	defer stopWithTimeout(t, tr)

	session := waitActiveSession(t, tr)
	tr.lastDataAt.Store(time.Now().Add(-time.Minute).UnixNano())
	tr.lastNetChange.Store(0)

	tr.NotifyNetworkChanged()

	deadline := time.Now().Add(2 * time.Second)
	for !session.isDone() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !session.isDone() {
		t.Fatal("an idle session was not reconnected after a network change")
	}
}

func waitActiveSession(t *testing.T, tr *wsTransport) *wsSession {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sess := tr.activeSession(); sess != nil {
			return sess
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no active session")
	return nil
}
