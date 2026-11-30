package yandex_telemost_squares

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/provider/telemost"
	"github.com/Esteviredzu/shampoore/internal/testutil/mediachannel"
)

func telemostSettings(t *testing.T, cfg telemost.Config) *app.Settings {
	t.Helper()
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &app.Settings{Type: "yandex_telemost_squares", Transport: raw}
}

func TestTelemostSquaresTwoWayE2EWithFakeMedia(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	broker := mediachannel.NewBroker()
	serverMedia, clientMedia := broker.Endpoints("squares-e2e")
	prev := newMediaRuntime
	calls := 0
	newMediaRuntime = func(ctx context.Context, cfg telemost.Config, logger logging.ContextLogger) (*MediaRuntime, error) {
		calls++
		media := serverMedia
		if calls > 1 {
			media = clientMedia
		}
		return &MediaRuntime{
			Media:             media,
			BypassHosts:       []string{"telemost.yandex.ru", "cloud-api.yandex.ru"},
			SetTransportReset: func(func()) {},
			Stop:              func(context.Context) error { return media.Close() },
		}, nil
	}
	t.Cleanup(func() { newMediaRuntime = prev })

	const namespace = "route-1"
	serverCfg := telemost.DefaultConfig()
	serverCfg.ConferenceID = "abc123"
	serverCfg.Namespace = namespace
	serverCfg.Multiuser = true
	serverCfg.Users = []auth.UserSpec{{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"}}
	serverSettings := telemostSettings(t, serverCfg)
	serverSettings.EncryptionPassword = "exit-key"
	serverSettings.ExitNodeID = "2"

	clientCfg := telemost.DefaultConfig()
	clientCfg.ConferenceID = "abc123"
	clientCfg.Namespace = namespace
	clientSettings := telemostSettings(t, clientCfg)
	clientSettings.UserID = "alice"
	clientSettings.EncryptionPassword = "alice-key"
	clientSettings.ExitNodeID = "2"

	logger := logging.New("telemost-squares-e2e", false)
	sink := &captureSink{}
	logger.AddSink(sink)

	serverRuntime, err := app.BuildRuntime(ctx, serverSettings, "server", logger)
	if err != nil {
		t.Fatalf("server runtime: %v", err)
	}
	if serverRuntime.SessionServer == nil {
		t.Fatal("server runtime has no session server")
	}
	serverRuntime.SessionServer.SetSessionHandler(func(hctx context.Context, mux multiplexing.StreamMultiplexer) error {
		for {
			stream, err := mux.AcceptStream(hctx)
			if err != nil {
				if hctx.Err() != nil {
					return nil
				}
				return err
			}
			go func(st multiplexing.Stream) {
				defer st.Close()
				_, _ = io.Copy(st, st)
			}(stream)
		}
	})
	if err := serverRuntime.SessionServer.Start(ctx); err != nil {
		t.Fatalf("start server session: %v", err)
	}
	if err := serverRuntime.Start(ctx); err != nil {
		t.Fatalf("start server runtime: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = serverRuntime.SessionServer.Stop(stopCtx)
		_ = serverRuntime.Stop(stopCtx)
	}()

	clientRuntime, err := app.BuildRuntime(ctx, clientSettings, "client", logger)
	if err != nil {
		t.Fatalf("client runtime: %v", err)
	}
	mux := tunnel.New(clientRuntime.Transport, logger, tunnel.Config{
		FlushThreshold: 4000,
		FlushInterval:  5 * time.Millisecond,
		UserID:         clientSettings.UserID,
		ExitNodeID:     clientSettings.ExitNodeID,
	})
	if err := mux.Start(ctx); err != nil {
		t.Fatalf("start client mux: %v", err)
	}
	if err := clientRuntime.Start(ctx); err != nil {
		t.Fatalf("start client runtime: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = mux.Stop(stopCtx)
		_ = clientRuntime.Stop(stopCtx)
	}()

	stream, err := mux.OpenStream(ctx, map[string]any{"host": "echo", "port": float64(80)})
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(15 * time.Second))
	payload := bytes.Repeat([]byte("telemost-squares-e2e-"), 32)
	if _, err := stream.Write(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, got); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo mismatch: %d bytes", len(got))
	}
	if logs := sink.String(); logs != "" &&
		(containsAny(logs, "message authentication failed", "undecryptable message")) {
		t.Fatalf("key desync in telemost squares e2e:\n%s", logs)
	}
}

type captureSink struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *captureSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *captureSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func containsAny(text string, needles ...string) bool {
	for _, needle := range needles {
		if strings.Contains(text, needle) {
			return true
		}
	}
	return false
}
