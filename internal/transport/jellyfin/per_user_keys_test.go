package jellyfin

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/auth"
)

func perUserRegistry(t *testing.T) *auth.UserRegistry {
	t.Helper()
	registry := auth.NewRegistry()
	for _, spec := range []auth.UserSpec{
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"},
		{UserID: "bob", Enabled: true, EncryptionPassword: "bob-key"},
	} {
		if err := registry.Upsert(spec); err != nil {
			t.Fatal(err)
		}
	}
	return registry
}

func TestPairE2EPerUserEncryptionKeys(t *testing.T) {
	broker, front, httpClient := newRelayBrokerFront(t, "")
	registry := perUserRegistry(t)
	exitSrv := newExitServer(t, front.URL, registry, httpClient)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	startExitServer(t, ctx, exitSrv, echoStreams)

	base := testConfig()
	base.URL = front.URL
	base.Role = "client"

	aliceCfg := base
	aliceCfg.UserID = "alice"
	_, aliceMux := startMux(t, aliceCfg, testExitNodeID, httpClient, "alice-key")

	bobCfg := base
	bobCfg.UserID = "bob"
	_, bobMux := startMux(t, bobCfg, testExitNodeID, httpClient, "bob-key")

	waitForPair(t, broker, 4)
	roundTrip(t, ctx, aliceMux, bytes.Repeat([]byte("alice-key-"), 512))
	roundTrip(t, ctx, bobMux, bytes.Repeat([]byte("bob-key-"), 512))
}

func TestPairE2EPerUserWrongKeyRejected(t *testing.T) {
	broker, front, httpClient := newRelayBrokerFront(t, "")
	registry := perUserRegistry(t)
	exitSrv := newExitServer(t, front.URL, registry, httpClient)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	startExitServer(t, ctx, exitSrv, echoStreams)

	cfg := testConfig()
	cfg.URL = front.URL
	cfg.Role = "client"
	cfg.UserID = "alice"
	_, mux := startMux(t, cfg, testExitNodeID, httpClient, "wrong-key")
	waitForPair(t, broker, 2)

	openCtx, openCancel := context.WithTimeout(ctx, 3*time.Second)
	defer openCancel()
	stream, err := mux.OpenStream(openCtx, map[string]any{"host": "media.example.com", "port": 443})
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
		t.Fatal("session with a wrong per-user key was accepted")
	}
}
