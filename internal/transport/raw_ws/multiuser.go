package raw_ws

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const sessionRetryDelay = time.Second

func roomForUser(room, userID string) string {
	room = strings.TrimSpace(room)
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return room
	}
	return room + "-" + userID
}

func buildUserRegistry(specs []auth.UserSpec) (*auth.UserRegistry, error) {
	registry := auth.NewRegistry()
	for _, spec := range specs {
		if err := registry.Upsert(spec); err != nil {
			return nil, fmt.Errorf("raw_ws: user %q: %w", spec.UserID, err)
		}
	}
	return registry, nil
}

type multiSession struct {
	userID string
	key    string
	cancel context.CancelFunc
}

type MultiServer struct {
	cfg      Config
	logger   logging.ContextLogger
	registry *auth.UserRegistry
	muxCfg   tunnel.Config
	password string

	exitNodeID string

	syncMu sync.Mutex

	mu          sync.Mutex
	handler     app.SessionHandler
	transportIn app.SessionTransportSink
	sessions    map[string]*multiSession
	ctx         context.Context
	cancel      context.CancelFunc
	started     bool
	unsubscribe func()
	wg          sync.WaitGroup
}

func newMultiServer(
	cfg Config,
	logger logging.ContextLogger,
	registry *auth.UserRegistry,
	eff app.Values,
) *MultiServer {
	return &MultiServer{
		cfg:      cfg,
		logger:   logger,
		registry: registry,
		muxCfg: tunnel.Config{
			FlushThreshold: eff.Int("mux_flush_threshold", 12000),
			FlushInterval:  time.Duration(eff.Int("mux_flush_ms", 20)) * time.Millisecond,
			FlushJitter:    time.Duration(eff.Int("mux_flush_jitter_ms", 10)) * time.Millisecond,
			Registry:       registry,
		},
		sessions: make(map[string]*multiSession),
	}
}

func (m *MultiServer) SetSessionHandler(handler app.SessionHandler) {
	m.mu.Lock()
	m.handler = handler
	m.mu.Unlock()
}

func (m *MultiServer) SetTransportSink(sink app.SessionTransportSink) {
	m.mu.Lock()
	m.transportIn = sink
	m.mu.Unlock()
}

func (m *MultiServer) SetExitNodeID(id string) {
	m.mu.Lock()
	m.exitNodeID = strings.TrimSpace(id)
	m.mu.Unlock()
}

func (m *MultiServer) SetEncryptionPassword(password string) {
	m.mu.Lock()
	m.password = strings.TrimSpace(password)
	m.mu.Unlock()
}

func (m *MultiServer) resolveKey(userID string) (string, error) {
	m.mu.Lock()
	registry := m.registry
	fallback := m.password
	m.mu.Unlock()
	if registry == nil || registry.Len() == 0 {
		return fallback, nil
	}
	return auth.NewRegistryPasswordResolver(registry, fallback)(userID)
}

func (m *MultiServer) transportSink() app.SessionTransportSink {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.transportIn
}

func (m *MultiServer) Start(ctx context.Context) error {
	m.mu.Lock()
	if m.started {
		m.mu.Unlock()
		return nil
	}
	m.ctx, m.cancel = context.WithCancel(ctx)
	m.started = true
	m.mu.Unlock()

	if m.registry != nil {
		unsub := m.registry.Subscribe(m.syncUsers)
		m.mu.Lock()
		m.unsubscribe = unsub
		m.mu.Unlock()
	}
	m.syncUsers()
	return nil
}

func (m *MultiServer) Stop(ctx context.Context) error {
	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		return nil
	}
	m.started = false
	cancel := m.cancel
	unsub := m.unsubscribe
	m.cancel = nil
	m.unsubscribe = nil
	sessions := make([]*multiSession, 0, len(m.sessions))
	for id, session := range m.sessions {
		sessions = append(sessions, session)
		delete(m.sessions, id)
	}
	m.mu.Unlock()

	if unsub != nil {
		unsub()
	}
	if cancel != nil {
		cancel()
	}
	for _, session := range sessions {
		session.cancel()
	}

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func (m *MultiServer) syncUsers() {
	m.syncMu.Lock()
	defer m.syncMu.Unlock()

	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		return
	}
	ctx := m.ctx
	sessions := make(map[string]*multiSession, len(m.sessions))
	for id, session := range m.sessions {
		sessions[id] = session
	}
	active := make(map[string]struct{})
	if m.registry != nil {
		for _, spec := range m.registry.ActiveUsers() {
			active[spec.UserID] = struct{}{}
		}
	}
	m.mu.Unlock()

	var toStop []*multiSession
	restart := make(map[string]struct{})
	for userID, session := range sessions {
		if _, ok := active[userID]; !ok {
			toStop = append(toStop, session)
			delete(sessions, userID)
			continue
		}

		if key, err := m.resolveKey(userID); err != nil || strings.TrimSpace(key) != session.key {
			toStop = append(toStop, session)
			restart[userID] = struct{}{}
			delete(sessions, userID)
		}
	}

	m.mu.Lock()
	for _, session := range toStop {
		if m.sessions[session.userID] == session {
			delete(m.sessions, session.userID)
		}
	}
	toStart := make([]string, 0, len(active))
	for userID := range active {
		if _, ok := m.sessions[userID]; !ok {
			toStart = append(toStart, userID)
		}
	}
	m.mu.Unlock()

	for _, session := range toStop {
		if _, ok := restart[session.userID]; ok {
			m.logger.Info("raw_ws: restarting user session after key change ", session.userID)
		} else {
			m.logger.Info("raw_ws: stopping user session ", session.userID)
		}
		session.cancel()
	}
	for _, userID := range toStart {
		m.startSession(ctx, userID)
	}
}

func (m *MultiServer) startSession(ctx context.Context, userID string) {
	if ctx == nil {
		return
	}
	sessionCtx, cancel := context.WithCancel(ctx)
	key, keyErr := m.resolveKey(userID)
	key = strings.TrimSpace(key)
	if keyErr != nil || key == "" {
		cancel()
		m.logger.Warn("raw_ws: user ", userID, " has no encryption key: ", keyErr)
		return
	}
	session := &multiSession{userID: userID, key: key, cancel: cancel}

	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		cancel()
		return
	}
	stale := m.sessions[userID]
	m.sessions[userID] = session
	m.wg.Add(1)
	m.mu.Unlock()

	if stale != nil && stale != session {
		m.logger.Info("raw_ws: replacing stale user session ", userID)
		stale.cancel()
	}

	m.logger.Info("raw_ws: starting user session ", userID, " (room=",
		roomForUser(m.cfg.Room, userID), ")")

	go func() {
		defer m.wg.Done()
		defer func() {
			m.mu.Lock()
			if m.sessions[userID] == session {
				delete(m.sessions, userID)
			}
			m.mu.Unlock()
			cancel()
		}()

		waitRetry := func() bool {
			select {
			case <-sessionCtx.Done():
				return false
			case <-time.After(sessionRetryDelay):
				return true
			}
		}

		for {
			if sessionCtx.Err() != nil {
				return
			}

			m.mu.Lock()
			handler := m.handler
			exitNodeID := m.exitNodeID
			m.mu.Unlock()

			cfg := m.cfg
			cfg.UserID = userID
			cfg.Multiuser = false
			var tr transport.Transport = newTransport(cfg, m.logger)
			if tr == nil {
				return
			}
			secured, err := security.WrapServerTransport(tr, security.ServerWrapOptions{
				Password:         key,
				UserID:           userID,
				ResolvePassword:  func(id string) (string, error) { return m.resolveKey(id) },
				RequireHandshake: true,
			}, m.logger)
			if err != nil {
				m.logger.Warn("raw_ws: user ", userID, " encryption: ", err)
				stopTransport(tr, 5*time.Second)
				if !waitRetry() {
					return
				}
				continue
			}
			tr = secured

			if sink := m.transportSink(); sink != nil {
				release, aggregated := sink(userID, tr)
				if release != nil {

					select {
					case <-sessionCtx.Done():
					case <-aggregated:
					}
					release()
					if sessionCtx.Err() != nil {
						return
					}
					if !waitRetry() {
						return
					}
					continue
				}
			}

			muxCfg := m.muxCfg
			muxCfg.UserID = userID
			muxCfg.ExitNodeID = exitNodeID
			muxCfg.Registry = m.registry
			mux := tunnel.New(tr, m.logger, muxCfg)

			if handler == nil {
				handler = func(ctx context.Context, mux multiplexing.StreamMultiplexer) error {
					select {
					case <-ctx.Done():
					case <-multiplexerDone(mux):
					}
					return ctx.Err()
				}
			}

			if err := mux.Start(sessionCtx); err != nil {
				if sessionCtx.Err() == nil {
					m.logger.Warn("raw_ws: user ", userID, " mux start: ", err)
				}
				stopTransport(tr, 5*time.Second)
				if !waitRetry() {
					return
				}
				continue
			}
			if err := handler(sessionCtx, mux); err != nil && sessionCtx.Err() == nil {
				m.logger.Warn("raw_ws: user ", userID, " session: ", err)
			}
			stopMultiplexer(mux, 5*time.Second, m.logger, "raw_ws: user "+userID)
			if sessionCtx.Err() != nil {
				return
			}
			if !waitRetry() {
				return
			}
		}
	}()
}

func multiplexerDone(mux multiplexing.StreamMultiplexer) <-chan struct{} {
	if m, ok := mux.(interface{ Done() <-chan struct{} }); ok {
		return m.Done()
	}
	return nil
}

func stopTransport(tr transport.Transport, timeout time.Duration) {
	if tr == nil {
		return
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = tr.Stop(stopCtx)
}

func stopMultiplexer(mux multiplexing.StreamMultiplexer, timeout time.Duration, logger logging.ContextLogger, prefix string) {
	if mux == nil {
		return
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := mux.Stop(stopCtx); err != nil && logger != nil {
		logger.Debug(prefix, " mux stop: ", err)
	}
}
