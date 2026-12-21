package sws

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestTransportStreamsThroughRelayStream(t *testing.T) {
	rs := newTestRelay()
	srv := httptest.NewServer(rs)
	defer srv.Close()

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()

	a := newTestTransport(srv.URL, false)
	b := newTestTransport(srv.URL, false)
	defer func() { _ = a.Stop(context.Background()) }()
	defer func() { _ = b.Stop(context.Background()) }()
	if err := a.Start(ctxA); err != nil {
		t.Fatalf("start a: %v", err)
	}
	if err := b.Start(ctxB); err != nil {
		t.Fatalf("start b: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		if rs.roomSize("room-1") == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("clients did not join the tunnel room (size=%d)", rs.roomSize("room-1"))
		}
		time.Sleep(20 * time.Millisecond)
	}

	deadline = time.Now().Add(10 * time.Second)
	for {
		err := a.Send(ctxA, []byte("hello-through-relay"))
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("send never succeeded: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	recvCtx, recvCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer recvCancel()
	data, err := b.Receive(recvCtx)
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	if string(data) != "hello-through-relay" {
		t.Fatalf("payload = %q", data)
	}
}

func TestTransportUsesTheSiteEndpointAndSubprotocol(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	var protocolSets [][]string

	rs := newTestRelay()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path+"?"+r.URL.RawQuery)
		protocolSets = append(protocolSets, websocket.Subprotocols(r))
		mu.Unlock()
		rs.ServeHTTP(w, r)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tr := newTestTransport(srv.URL, false)
	defer func() { _ = tr.Stop(context.Background()) }()
	if err := tr.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for rs.roomSize("room-1") < 1 {
		if time.Now().After(deadline) {
			t.Fatalf("the client never joined the tunnel room (size=%d)", rs.roomSize("room-1"))
		}
		time.Sleep(20 * time.Millisecond)
	}

	mu.Lock()
	gotPaths := append([]string(nil), paths...)
	gotProtocols := append([][]string(nil), protocolSets...)
	mu.Unlock()

	for _, path := range gotPaths {
		if !strings.HasPrefix(path, "/ws/stream") {
			continue
		}
		if strings.Contains(path, "?") && strings.TrimSuffix(path[strings.Index(path, "?"):], "?") != "" {
			t.Fatalf("the tunnel used a query string like a legacy client: %q", path)
		}
	}
	if len(gotProtocols) == 0 {
		t.Fatal("the server observed no upgrade")
	}
	last := gotProtocols[len(gotProtocols)-1]
	if len(last) != 1 || last[0] != SubprotocolTelemetry {
		t.Fatalf("offered subprotocols = %v, want only %q", last, SubprotocolTelemetry)
	}
}
