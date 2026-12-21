package mimic

import (
	"context"
	"fmt"
	"net/http"
	"sync"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/httpstream"
	"github.com/Esteviredzu/shampoore/internal/transport/muserserver"
)

var exitSessionRetryDelay = muserserver.DefaultRetry

type MultiServer struct {
	spec    Spec
	cfg     Config
	profile httpstream.MimicProfile
	logger  logging.ContextLogger

	srv *muserserver.Server

	mu          sync.Mutex
	httpClient  *http.Client
	handler     app.SessionHandler
	transportIn app.SessionTransportSink
}

func NewMultiServer(
	spec Spec,
	profile httpstream.MimicProfile,
	cfg Config,
	logger logging.ContextLogger,
	registry *auth.UserRegistry,
	password string,
	muxCfg tunnel.Config,
) *MultiServer {
	if logger == nil {
		logger = logging.New(spec.Kind, false)
	}
	m := &MultiServer{spec: spec, cfg: cfg, profile: profile, logger: logger}
	m.srv = muserserver.New(muserserver.Spec{
		Name:     spec.Kind,
		Registry: registry,
		Mux:      muxCfg,
		Password: password,
		Key: func(fallback, userID string) (string, error) {
			return auth.NewRegistryPasswordResolver(registry, fallback)(userID)
		},
		Dial: m.dial,
		Describe: func(userID string) string {
			return "url=" + cfg.URL
		},
	}, logger)
	return m
}

func (m *MultiServer) dial(ctx context.Context, sess muserserver.UserSession) (transport.Transport, error) {
	m.mu.Lock()
	httpClient := m.httpClient
	m.mu.Unlock()

	cfg := m.cfg
	cfg.UserID = sess.UserID
	cfg.Multiuser = false
	cfg.Users = nil
	if cfg.Role == "" {
		cfg.Role = "exit"
	}
	client, err := NewClient(m.spec.Kind, m.spec.Engine, m.profile, cfg, sess.ExitNodeID, httpClient, m.logger)
	if err != nil {
		return nil, err
	}

	secured, err := security.WrapServerTransport(client, security.ServerWrapOptions{
		Password:         sess.Key,
		UserID:           sess.UserID,
		ResolvePassword:  sess.ResolvePassword,
		RequireHandshake: true,
	}, m.logger)
	if err != nil {
		_ = client.Stop(context.Background())
		return nil, fmt.Errorf("%s: wrap encryption: %w", m.spec.Kind, err)
	}
	return secured, nil
}

func (m *MultiServer) srvRegistry() *auth.UserRegistry {
	if m.srv == nil {
		return nil
	}
	return m.srv.Registry()
}

func (m *MultiServer) SetHTTPClient(client *http.Client) {
	m.mu.Lock()
	m.httpClient = client
	m.mu.Unlock()
}

func (m *MultiServer) SetSessionHandler(handler app.SessionHandler) {
	m.srv.SetSessionHandler(handler)
}

func (m *MultiServer) SetTransportSink(sink app.SessionTransportSink) {
	m.srv.SetTransportSink(sink)
}

func (m *MultiServer) SetExitNodeID(id string) {
	m.srv.SetExitNodeID(id)
}

func (m *MultiServer) ConfigureMux(fn func(*tunnel.Config)) {
	if fn == nil {
		return
	}
	m.srv.ConfigureMux(func(cfg *tunnel.Config, _ string) { fn(cfg) })
}

func (m *MultiServer) Start(ctx context.Context) error { return m.srv.Start(ctx) }

func (m *MultiServer) Stop(ctx context.Context) error { return m.srv.Stop(ctx) }

func (m *MultiServer) WalkLayers() []transport.Layer { return m.srv.WalkLayers() }

func (m *MultiServer) SessionCount() int { return m.srv.SessionCount() }

func (m *MultiServer) SessionMux(userID string) multiplexing.StreamMultiplexer {
	return m.srv.SessionMux(userID)
}

var (
	_ app.SessionServer     = (*MultiServer)(nil)
	_ app.AggregableSession = (*MultiServer)(nil)
	_ transport.Telemetry   = (*MultiServer)(nil)
)
