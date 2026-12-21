package sws

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport/muserserver"
)

func TestMultiuserExitSessionRecreationRecovers(t *testing.T) {
	relay := newTestRelay()
	srv := httptest.NewServer(relay)
	defer srv.Close()

	registry := testUserRegistry(t, "alice")
	logger := logging.New("recreate-exit", false)
	sink := &logSink{}
	logger.AddSink(sink)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	restoreRefresh := security.SetHandshakeRefreshWindow(2 * time.Second)
	defer restoreRefresh()

	client := encryptedMultiuserClientWithTimeout(t, srv.URL, "base", "alice", "alice-key", 3*time.Second)
	if err := client.Start(ctx); err != nil {
		t.Fatalf("client start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = client.Stop(stopCtx)
	}()

	newExit := func() *muserserver.Server {
		server := NewMultiServer(Config{
			ServerURL:       srv.URL,
			Room:            "base",
			Password:        "secret",
			AllowInsecureWS: true,
			Multiuser:       true,
		}, logger, registry, app.Values{
			"mux_flush_ms":        5,
			"mux_flush_threshold": 12000,
		})
		server.SetEncryptionPassword("alice-key")
		server.SetSessionHandler(echoHandler)
		if err := server.Start(ctx); err != nil {
			t.Fatalf("server start: %v", err)
		}
		return server
	}

	first := newExit()
	waitUntil(t, 8*time.Second, "first exit joined", func() bool {
		return relay.roomSize("base-alice") >= 2
	})
	var lastErr error
	for attempt := 0; attempt < 60; attempt++ {
		if lastErr = roundTripMux(ctx, client, []byte("before-restart")); lastErr == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("first session never worked: %v", lastErr)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = first.Stop(stopCtx)
	stopCancel()

	waitUntil(t, 8*time.Second, "client alone in the room", func() bool {
		return relay.roomSize("base-alice") <= 1
	})

	second := newExit()
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = second.Stop(stopCtx)
	}()
	waitUntil(t, 8*time.Second, "second exit joined", func() bool {
		return relay.roomSize("base-alice") >= 2
	})

	for attempt := 0; attempt < 120; attempt++ {
		if lastErr = roundTripMux(ctx, client, []byte("after-restart")); lastErr == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("recreated exit never recovered: %v\n%s", lastErr, sink.String())
	}
	if strings.Contains(sink.String(), "user handshake is required") {
		t.Fatalf("recreated exit tore the session down:\n%s", sink.String())
	}
}

func encryptedMultiuserClientWithTimeout(t *testing.T, relayURL, baseRoom, userID, key string, pingTimeout time.Duration) *tunnel.TunnelMultiplexer {
	t.Helper()
	cfg := Config{
		ServerURL:       relayURL,
		Room:            baseRoom,
		Password:        "secret",
		AllowInsecureWS: true,
		UserID:          userID,
	}
	tr := NewTransport(cfg, testLogger{})
	tr.reconnectDelay = 20 * time.Millisecond
	wrapped, err := security.WrapTransportWithIdentity(tr, key, security.RoleClient, testLogger{},
		security.PipeIdentity{UserID: userID})
	if err != nil {
		t.Fatalf("wrap client %s: %v", userID, err)
	}
	return tunnel.New(wrapped, testLogger{}, tunnel.Config{
		FlushThreshold: 12000,
		FlushInterval:  5 * time.Millisecond,
		UserID:         userID,
		ExitNodeID:     "exit-1",
		PingTimeout:    pingTimeout,
	})
}

var _ multiplexing.StreamMultiplexer
