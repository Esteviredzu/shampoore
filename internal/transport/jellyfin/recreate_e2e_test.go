package jellyfin

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/mimic"
)

func TestPairE2EExitSessionRecreationRecovers(t *testing.T) {
	broker, front, httpClient := newRelayBrokerFront(t, "")
	registry := testRegistry(t, "alice")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	restoreRefresh := security.SetHandshakeRefreshWindow(2 * time.Second)
	defer restoreRefresh()

	firstExit := newExitServer(t, front.URL, registry, httpClient)
	startExitServer(t, ctx, firstExit, echoStreams)

	cfg := testConfig()
	cfg.URL = front.URL
	cfg.UserID = "alice"
	cfg.Role = "client"
	raw, err := mimic.NewClient("jellyfin", "shttps", profileFor(cfg.UTLSProfile), cfg, testExitNodeID, httpClient, testLogger{})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if err := raw.Start(ctx); err != nil {
		t.Fatalf("client start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = raw.Stop(stopCtx)
	}()

	secured, err := security.WrapTransportWithIdentity(raw, testPipeSecret, security.RoleClient, testLogger{},
		security.PipeIdentity{UserID: "alice"})
	if err != nil {
		t.Fatalf("wrap client: %v", err)
	}
	mux := tunnel.New(secured, testLogger{}, tunnel.Config{
		FlushThreshold: 12000,
		FlushInterval:  5 * time.Millisecond,
		UserID:         "alice",
		ExitNodeID:     testExitNodeID,
		PingTimeout:    3 * time.Second,
	})
	if err := mux.Start(ctx); err != nil {
		t.Fatalf("mux start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = mux.Stop(stopCtx)
	}()

	waitForPair(t, broker, 1)
	roundTrip(t, ctx, mux, bytes.Repeat([]byte("before-recreate-"), 64))

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = firstExit.Stop(stopCtx)
	stopCancel()

	secondExit := newExitServer(t, front.URL, registry, httpClient)
	startExitServer(t, ctx, secondExit, echoStreams)

	var lastErr error
	for attempt := 0; attempt < 120; attempt++ {
		lastErr = tryRoundTrip(ctx, mux, bytes.Repeat([]byte("after-recreate-"), 64))
		if lastErr == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("recreated exit never recovered: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatalf("recreated exit never recovered: %v", lastErr)
}

func tryRoundTrip(ctx context.Context, mux multiplexing.StreamMultiplexer, payload []byte) error {
	stream, err := mux.OpenStream(ctx, map[string]any{"host": "media.example.com", "port": 443})
	if err != nil {
		return err
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := stream.Write(payload); err != nil {
		return err
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, got); err != nil {
		return err
	}
	if !bytes.Equal(got, payload) {
		return fmt.Errorf("echo mismatch")
	}
	return nil
}
