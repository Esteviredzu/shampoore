package raw_ws

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/relay"
)

type logSink struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *logSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestRawWSClientBeforeExitKeepsSPV3Handshake(t *testing.T) {
	relayServer := relay.New("secret")
	httpSrv := httptest.NewServer(relayServer)
	defer httpSrv.Close()

	registry := testUserRegistry(t, "alice")
	logger := logging.New("raw-ws-late-join", false)
	sink := &logSink{}
	logger.AddSink(sink)

	server := newMultiServer(Config{
		ServerURL:       httpSrv.URL,
		Room:            "base",
		Password:        "secret",
		AllowInsecureWS: true,
		Multiuser:       true,
	}, logger, registry, app.Values{
		"mux_flush_ms":        5,
		"mux_flush_threshold": 12000,
	})
	server.SetEncryptionPassword("route-key")
	server.SetSessionHandler(echoHandler)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client := encryptedMultiuserClient(t, httpSrv.URL, "base", "alice", "alice-key")
	if err := client.Start(ctx); err != nil {
		t.Fatalf("client start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = client.Stop(stopCtx)
	}()

	time.Sleep(700 * time.Millisecond)

	if err := server.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = server.Stop(stopCtx)
	}()

	waitUntil(t, 8*time.Second, "client and exit in one room", func() bool {
		return relayServer.RoomSize("base-alice") >= 2
	})

	if err := roundTripMux(ctx, client, []byte("late-join-payload")); err != nil {
		t.Fatalf("round trip after late join: %v", err)
	}
	if logs := sink.String(); strings.Contains(logs, "authentication failed") || strings.Contains(logs, "undecryptable") {
		t.Fatalf("SPV3 handshake failed after a late join:\n%s", logs)
	}
}
