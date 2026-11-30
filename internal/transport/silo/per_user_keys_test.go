package silo

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
)

func perUserSiloClient(t *testing.T, userID, key string, store *fakeStore, lg logging.ContextLogger) *tunnel.TunnelMultiplexer {
	t.Helper()
	cfg := e2eSiloConfig(userID)
	pipe, err := newPipeWithStore(&cfg, "client", lg, store)
	if err != nil {
		t.Fatalf("client pipe %s: %v", userID, err)
	}
	secured, err := wrapEncryptionForUser(pipe, key, "client", userID, lg)
	if err != nil {
		t.Fatalf("client encryption %s: %v", userID, err)
	}
	return tunnel.New(newTransport(secured), lg, tunnel.Config{
		FlushThreshold: 1 << 20,
		FlushInterval:  5 * time.Millisecond,
		UserID:         userID,
		ExitNodeID:     "42",
	})
}

func TestPerUserEncryptionIsolation(t *testing.T) {
	store := newFakeStore("shared-bucket")
	registry := auth.NewRegistry()
	for _, spec := range []auth.UserSpec{
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"},
		{UserID: "bob", Enabled: true, EncryptionPassword: "bob-key"},
	} {
		if err := registry.Upsert(spec); err != nil {
			t.Fatal(err)
		}
	}
	lg := logging.New("silo-user-keys", false)
	server := newMultiServer(e2eServerConfig(), lg, registry, "route-key", store, app.Values{
		"mux_flush_ms":        5,
		"mux_flush_threshold": 12000,
	})
	server.SetExitNodeID("42")
	server.SetSessionHandler(echoAllStreams)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := server.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = server.Stop(stopCtx)
	}()

	clients := map[string]*tunnel.TunnelMultiplexer{
		"alice": perUserSiloClient(t, "alice", "alice-key", store, lg),
		"bob":   perUserSiloClient(t, "bob", "bob-key", store, lg),
	}
	for _, mux := range clients {
		if err := mux.Start(ctx); err != nil {
			t.Fatalf("mux start: %v", err)
		}
		mux := mux
		defer func() {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer stopCancel()
			_ = mux.Stop(stopCtx)
		}()
	}

	errCh := make(chan error, len(clients))
	for id, mux := range clients {
		id, mux := id, mux
		go func() {
			stream, err := mux.OpenStream(ctx, map[string]any{"host": "echo", "port": float64(80)})
			if err != nil {
				errCh <- err
				return
			}
			defer stream.Close()
			payload := []byte("payload-" + id)
			_ = stream.SetDeadline(time.Now().Add(10 * time.Second))
			if _, err := stream.Write(payload); err != nil {
				errCh <- err
				return
			}
			buf := make([]byte, len(payload))
			_, err = io.ReadFull(stream, buf)
			errCh <- err
		}()
	}
	for i := 0; i < len(clients); i++ {
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("round trip: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Fatal("timed out waiting for per-user round trips")
		}
	}
}

func TestPerUserWrongKeyIsRejected(t *testing.T) {
	store := newFakeStore("shared-bucket")
	registry := auth.NewRegistry()
	if err := registry.Upsert(auth.UserSpec{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"}); err != nil {
		t.Fatal(err)
	}
	lg := logging.New("silo-user-keys", false)
	server := newMultiServer(e2eServerConfig(), lg, registry, "route-key", store, app.Values{
		"mux_flush_ms":        5,
		"mux_flush_threshold": 12000,
	})
	server.SetSessionHandler(echoAllStreams)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = server.Stop(stopCtx)
	}()

	bad := perUserSiloClient(t, "alice", "wrong-key", store, lg)
	if err := bad.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = bad.Stop(stopCtx)
	}()

	openCtx, openCancel := context.WithTimeout(ctx, 3*time.Second)
	defer openCancel()
	stream, err := bad.OpenStream(openCtx, map[string]any{"host": "echo", "port": float64(80)})
	if err != nil {
		return
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := stream.Write([]byte("payload")); err != nil {
		return
	}
	buf := make([]byte, 7)
	if _, err := io.ReadFull(stream, buf); err == nil {
		t.Fatal("session with a wrong encryption key was accepted")
	}
}
