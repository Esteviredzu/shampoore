package bond

import (
	"bytes"
	"context"
	"io"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/sws/relay"
)

func TestBondPerUserEncryptionIsolation(t *testing.T) {
	relayServer := relay.New(tubesRelayPass)
	relayHTTP := httptest.NewServer(relayServer)
	t.Cleanup(relayHTTP.Close)

	logger := &captureLogger{}
	registry := auth.NewRegistry()
	for _, spec := range []auth.UserSpec{
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"},
		{UserID: "bob", Enabled: true, EncryptionPassword: "bob-key"},
	} {
		if err := registry.Upsert(spec); err != nil {
			t.Fatal(err)
		}
	}
	users := []auth.UserSpec{
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"},
		{UserID: "bob", Enabled: true, EncryptionPassword: "bob-key"},
	}

	names := []string{"0-raw", "1-raw"}
	var children []app.SessionServer
	var clientTransports [2]map[string]transport.Transport
	for i, name := range names {
		room := name + "-room"
		serverJSON := tubesJSON(t, swsServerConfig(relayHTTP.URL, room, users))
		serverRes := buildSubflow(t, "server", "sws", serverJSON, "", "42", tubesPassword, logger)
		children = append(children, serverRes.SessionServer)
		clientTransports[i] = map[string]transport.Transport{}
		for _, user := range []string{"alice", "bob"} {
			key := user + "-key"
			clientJSON := tubesJSON(t, swsClientConfig(relayHTTP.URL, room, user))
			clientRes := buildSubflow(t, "client", "sws", clientJSON, user, "42", key, logger)
			clientTransports[i][user] = clientRes.Transport
		}
	}

	cfg := tunnel.Config{FlushThreshold: 8192, FlushInterval: 5 * time.Millisecond, Registry: registry}
	aggregator := NewServer(names, children, logger, cfg, registry)
	aggregator.SetExitNodeID("42")
	aggregator.SetSessionHandler(func(hctx context.Context, mux multiplexing.StreamMultiplexer) error {
		return bottomlessEcho(hctx, mux)
	})
	for i, child := range children {
		agg, ok := child.(app.AggregableSession)
		if !ok {
			t.Fatalf("child %d is not aggregable", i)
		}
		agg.SetTransportSink(aggregator.Sink(names[i]))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := aggregator.Start(ctx); err != nil {
		t.Fatalf("aggregator start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		_ = aggregator.Stop(stopCtx)
	})

	muxes := map[string]*Mux{}
	var wg sync.WaitGroup
	for _, user := range []string{"alice", "bob"} {
		transports := []transport.Transport{clientTransports[0][user], clientTransports[1][user]}
		bm, err := NewMux(transports, names, logger)
		if err != nil {
			t.Fatalf("%s bond mux: %v", user, err)
		}
		bm.SetIdentity(user, "42")
		if err := bm.Start(ctx); err != nil {
			t.Fatalf("%s bond mux start: %v", user, err)
		}
		muxes[user] = bm
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		for _, bm := range muxes {
			_ = bm.Stop(stopCtx)
		}
	})

	errCh := make(chan error, len(muxes))
	for user, bm := range muxes {
		user, bm := user, bm
		wg.Add(1)
		go func() {
			defer wg.Done()
			stream, err := bm.OpenStream(ctx, map[string]any{"host": "example.com", "port": 443})
			if err != nil {
				errCh <- err
				return
			}
			defer stream.Close()
			payload := bytes.Repeat([]byte(user+"-payload-"), 512)
			_ = stream.SetDeadline(time.Now().Add(20 * time.Second))
			if _, err := stream.Write(payload); err != nil {
				errCh <- err
				return
			}
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(stream, got); err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(got, payload) {
				errCh <- io.ErrUnexpectedEOF
				return
			}
			errCh <- nil
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("bond per-user round trip: %v\n%s", err, logger.dump())
		}
	}
}

func swsServerConfig(serverURL, room string, users []auth.UserSpec) map[string]any {
	return map[string]any{
		"server_url":        serverURL,
		"room":              room,
		"password":          tubesRelayPass,
		"allow_insecure_ws": true,
		"multiuser":         true,
		"users":             users,
	}
}

func swsClientConfig(serverURL, room, userID string) map[string]any {
	return map[string]any{
		"server_url":        serverURL,
		"room":              room,
		"password":          tubesRelayPass,
		"allow_insecure_ws": true,
		"batch":             true,
		"user_id":           userID,
	}
}
