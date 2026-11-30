package raw_ws

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	httptest "net/http/httptest"
)

func encryptedMultiuserClient(t *testing.T, relayURL, baseRoom, userID, key string) *tunnel.TunnelMultiplexer {
	t.Helper()
	cfg := Config{
		ServerURL:       relayURL,
		Room:            baseRoom,
		Password:        "secret",
		AllowInsecureWS: true,
		UserID:          userID,
	}
	tr := newTransport(cfg, testLogger{})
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
	})
}

func roundTripMux(ctx context.Context, mux *tunnel.TunnelMultiplexer, payload []byte) error {
	stream, err := mux.OpenStream(ctx, map[string]any{"host": "echo", "port": float64(80)})
	if err != nil {
		return err
	}
	defer stream.Close()
	if _, err := stream.Write(payload); err != nil {
		return err
	}
	buf := make([]byte, len(payload))
	_, err = io.ReadFull(stream, buf)
	if err == nil && string(buf) != string(payload) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func TestPerUserEncryptionKeysIsolateTraffic(t *testing.T) {
	relay := newTestRelay()
	srv := httptest.NewServer(relay)
	defer srv.Close()

	registry := auth.NewRegistry()
	for _, spec := range []auth.UserSpec{
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"},
		{UserID: "bob", Enabled: true, EncryptionPassword: "bob-key"},
	} {
		if err := registry.Upsert(spec); err != nil {
			t.Fatal(err)
		}
	}
	server := newMultiServer(Config{
		ServerURL:       srv.URL,
		Room:            "base",
		Password:        "secret",
		AllowInsecureWS: true,
		Multiuser:       true,
	}, testLogger{}, registry, app.Values{
		"mux_flush_ms":        5,
		"mux_flush_threshold": 12000,
	})
	server.SetEncryptionPassword("route-key")
	server.SetSessionHandler(echoHandler)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := server.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = server.Stop(stopCtx)
	}()

	waitUntil(t, 5*time.Second, "server rooms", func() bool {
		return relay.roomSize("base-alice") >= 1 && relay.roomSize("base-bob") >= 1
	})

	alice := encryptedMultiuserClient(t, srv.URL, "base", "alice", "alice-key")
	bob := encryptedMultiuserClient(t, srv.URL, "base", "bob", "bob-key")
	if err := alice.Start(ctx); err != nil {
		t.Fatalf("alice start: %v", err)
	}
	if err := bob.Start(ctx); err != nil {
		t.Fatalf("bob start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = alice.Stop(stopCtx)
		_ = bob.Stop(stopCtx)
	}()

	waitUntil(t, 5*time.Second, "clients connected", func() bool {
		return relay.roomSize("base-alice") >= 2 && relay.roomSize("base-bob") >= 2
	})

	errCh := make(chan error, 2)
	go func() { errCh <- roundTripMux(ctx, alice, []byte("alice-payload")) }()
	go func() { errCh <- roundTripMux(ctx, bob, []byte("bob-payload!!")) }()
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("per-user round trip: %v", err)
		}
	}
	for _, id := range []string{"alice", "bob"} {
		info, ok := registry.Get(id)
		if !ok || info.Usage.UploadBytes == 0 || info.Usage.DownloadBytes == 0 {
			t.Fatalf("traffic for %s = %+v", id, info.Usage)
		}
	}
}

func TestPerUserWrongKeyIsRejected(t *testing.T) {
	relay := newTestRelay()
	srv := httptest.NewServer(relay)
	defer srv.Close()

	registry := auth.NewRegistry()
	if err := registry.Upsert(auth.UserSpec{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"}); err != nil {
		t.Fatal(err)
	}
	server := newMultiServer(Config{
		ServerURL:       srv.URL,
		Room:            "base",
		Password:        "secret",
		AllowInsecureWS: true,
		Multiuser:       true,
	}, testLogger{}, registry, app.Values{
		"mux_flush_ms":        5,
		"mux_flush_threshold": 12000,
	})
	server.SetEncryptionPassword("route-key")
	server.SetSessionHandler(echoHandler)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = server.Stop(stopCtx)
	}()
	waitUntil(t, 5*time.Second, "server room", func() bool { return relay.roomSize("base-alice") >= 1 })

	bad := encryptedMultiuserClient(t, srv.URL, "base", "alice", "wrong-key")
	if err := bad.Start(ctx); err != nil {
		t.Fatalf("bad client start: %v", err)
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
	buf := make([]byte, len("payload"))
	if _, err := io.ReadFull(stream, buf); err == nil {
		t.Fatal("session with a wrong encryption key was accepted")
	}
}
