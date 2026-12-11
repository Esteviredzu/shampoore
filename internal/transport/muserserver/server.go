package muserserver

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const (
	DefaultRetry = time.Second

	DefaultStopTimeout = 5 * time.Second
)

type UserSession struct {
	UserID     string
	ExitNodeID string

	Key string

	ResolvePassword func(userID string) (string, error)
}

type Spec struct {
	Name string

	Registry *auth.UserRegistry

	Mux tunnel.Config

	Retry time.Duration

	Dial func(ctx context.Context, sess UserSession) (transport.Transport, error)

	Password string

	Key func(password, userID string) (string, error)

	ConfigureMux func(cfg *tunnel.Config, userID string)

	Describe func(userID string) string
}

type Server struct {
	spec   Spec
	logger logging.ContextLogger

	exitNodeID string
	syncMu     sync.Mutex

	mu          sync.Mutex
	handler     app.SessionHandler
	transportIn app.SessionTransportSink
	sessions    map[string]*userSession
	ctx         context.Context
	cancel      context.CancelFunc
	started     bool
	unsubscribe func()
	wg          sync.WaitGroup
}

type userSession struct {
	userID string
	key    string
	cancel context.CancelFunc

	mu  sync.Mutex
	mux multiplexing.StreamMultiplexer
}

func (s *userSession) setMux(mux multiplexing.StreamMultiplexer) {
	s.mu.Lock()
	s.mux = mux
	s.mu.Unlock()
}

func (s *userSession) currentMux() multiplexing.StreamMultiplexer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mux
}

func New(spec Spec, logger logging.ContextLogger) *Server {
	if spec.Retry <= 0 {
		spec.Retry = DefaultRetry
	}
	spec.Mux.Registry = spec.Registry
	if logger == nil {
		logger = logging.New(spec.Name, false)
	}
	return &Server{
		spec:     spec,
		logger:   logger,
		sessions: make(map[string]*userSession),
	}
}

func (s *Server) Name() string { return s.spec.Name }

func (s *Server) Registry() *auth.UserRegistry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spec.Registry
}

func (s *Server) SetSessionHandler(handler app.SessionHandler) {
	s.mu.Lock()
	s.handler = handler
	s.mu.Unlock()
}

func (s *Server) SetTransportSink(sink app.SessionTransportSink) {
	s.mu.Lock()
	s.transportIn = sink
	s.mu.Unlock()
}

func (s *Server) SetExitNodeID(id string) {
	s.mu.Lock()
	s.exitNodeID = strings.TrimSpace(id)
	s.mu.Unlock()
}

func (s *Server) SetEncryptionPassword(password string) {
	s.mu.Lock()
	s.spec.Password = strings.TrimSpace(password)
	s.mu.Unlock()
}

func (s *Server) Password() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spec.Password
}

func (s *Server) ConfigureMux(fn func(*tunnel.Config, string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.spec.ConfigureMux = fn
}

func (s *Server) password() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spec.Password
}

func (s *Server) transportSink() app.SessionTransportSink {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transportIn
}

func (s *Server) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return nil
	}
	s.ctx, s.cancel = context.WithCancel(ctx)
	s.started = true
	s.mu.Unlock()

	if s.spec.Registry != nil {
		unsub := s.spec.Registry.Subscribe(s.syncUsers)
		s.mu.Lock()
		s.unsubscribe = unsub
		s.mu.Unlock()
	}
	s.syncUsers()
	return nil
}

func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	s.started = false
	cancel := s.cancel
	unsub := s.unsubscribe
	s.cancel = nil
	s.unsubscribe = nil
	sessions := make([]*userSession, 0, len(s.sessions))
	for id, session := range s.sessions {
		sessions = append(sessions, session)
		delete(s.sessions, id)
	}
	s.mu.Unlock()

	if unsub != nil {
		unsub()
	}
	if cancel != nil {
		cancel()
	}
	for _, session := range sessions {
		session.cancel()
	}

	if ctx == nil {
		var stopCancel context.CancelFunc
		ctx, stopCancel = context.WithTimeout(context.Background(), DefaultStopTimeout)
		defer stopCancel()
	}
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) syncUsers() {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()

	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return
	}
	ctx := s.ctx
	sessions := make(map[string]*userSession, len(s.sessions))
	for id, session := range s.sessions {
		sessions[id] = session
	}
	active := make(map[string]struct{})
	if s.spec.Registry != nil {
		for _, spec := range s.spec.Registry.ActiveUsers() {
			active[spec.UserID] = struct{}{}
		}
	}
	s.mu.Unlock()

	var toStop []*userSession
	restart := make(map[string]struct{})
	for userID, session := range sessions {
		if _, ok := active[userID]; !ok {
			toStop = append(toStop, session)
			delete(sessions, userID)
			continue
		}
		if s.spec.Key == nil {
			continue
		}
		if key, err := s.spec.Key(s.password(), userID); err != nil || strings.TrimSpace(key) != session.key {
			toStop = append(toStop, session)
			restart[userID] = struct{}{}
			delete(sessions, userID)
		}
	}

	s.mu.Lock()
	for _, session := range toStop {
		if s.sessions[session.userID] == session {
			delete(s.sessions, session.userID)
		}
	}
	toStart := make([]string, 0, len(active))
	for userID := range active {
		if _, ok := s.sessions[userID]; !ok {
			toStart = append(toStart, userID)
		}
	}
	s.mu.Unlock()

	for _, session := range toStop {
		if _, ok := restart[session.userID]; ok {
			s.logger.Info(s.spec.Name+": restarting user session after key change ", session.userID)
		} else {
			s.logger.Info(s.spec.Name+": stopping user session ", session.userID)
		}
		session.cancel()
	}
	for _, userID := range toStart {
		s.startSession(ctx, userID)
	}
}

func (s *Server) startSession(ctx context.Context, userID string) {
	if ctx == nil {
		return
	}
	sessionCtx, cancel := context.WithCancel(ctx)

	key := strings.TrimSpace(s.password())
	if s.spec.Key != nil {
		resolved, keyErr := s.spec.Key(s.password(), userID)
		if keyErr != nil {
			cancel()
			s.logger.Warn(s.spec.Name+": user ", userID, " has no encryption key: ", keyErr)
			return
		}
		key = strings.TrimSpace(resolved)
	}
	session := &userSession{userID: userID, key: key, cancel: cancel}

	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		cancel()
		return
	}
	stale := s.sessions[userID]
	s.sessions[userID] = session
	s.wg.Add(1)
	s.mu.Unlock()

	if stale != nil && stale != session {
		s.logger.Info(s.spec.Name+": replacing stale user session ", userID)
		stale.cancel()
	}

	logLine := s.spec.Name + ": starting user session " + userID
	if s.spec.Describe != nil {
		logLine += " (" + s.spec.Describe(userID) + ")"
	}
	s.logger.Info(logLine)

	go func() {
		defer s.wg.Done()
		defer func() {
			s.mu.Lock()
			if s.sessions[userID] == session {
				delete(s.sessions, userID)
			}
			s.mu.Unlock()
			cancel()
		}()

		waitRetry := func() bool {
			return stealth.SleepCtx(sessionCtx, stealth.Jitter(stealth.JitterSpec{
				Base: s.spec.Retry, Spread: 0.25, Min: s.spec.Retry,
			})) == nil
		}

		for {
			if sessionCtx.Err() != nil {
				return
			}

			s.mu.Lock()
			handler := s.handler
			exitNodeID := s.exitNodeID
			s.mu.Unlock()

			tr, err := s.spec.Dial(sessionCtx, UserSession{
				UserID:     userID,
				ExitNodeID: exitNodeID,
				Key:        session.key,
				ResolvePassword: func(id string) (string, error) {
					if s.spec.Key == nil {
						return s.password(), nil
					}
					return s.spec.Key(s.password(), id)
				},
			})
			if err != nil {
				s.logger.Warn(s.spec.Name+": user ", userID, " dial: ", err)
				if !waitRetry() {
					return
				}
				continue
			}
			if tr == nil {
				return
			}

			if sink := s.transportSink(); sink != nil {
				release, aggregated := sink(userID, tr)
				if release != nil {
					select {
					case <-sessionCtx.Done():
					case <-aggregated:
					}
					release()
					StopTransport(tr)
					if sessionCtx.Err() != nil {
						return
					}
					if !waitRetry() {
						return
					}
					continue
				}

				StopTransport(tr)
				if !waitRetry() {
					return
				}
				continue
			}

			muxCfg := s.spec.Mux
			muxCfg.UserID = userID
			muxCfg.ExitNodeID = exitNodeID
			muxCfg.Registry = s.spec.Registry
			if s.spec.ConfigureMux != nil {
				s.spec.ConfigureMux(&muxCfg, userID)
			}
			mux := tunnel.New(tr, s.logger, muxCfg)

			h := handler
			if h == nil {
				h = func(ctx context.Context, mux multiplexing.StreamMultiplexer) error {
					select {
					case <-ctx.Done():
					case <-MultiplexerDone(mux):
					}
					return ctx.Err()
				}
			}

			if err := mux.Start(sessionCtx); err != nil {
				if sessionCtx.Err() == nil {
					s.logger.Warn(s.spec.Name+": user ", userID, " mux start: ", err)
				}
				StopTransport(tr)
				if !waitRetry() {
					return
				}
				continue
			}
			session.setMux(mux)
			if err := h(sessionCtx, mux); err != nil && sessionCtx.Err() == nil {
				s.logger.Warn(s.spec.Name+": user ", userID, " session: ", err)
			}
			session.setMux(nil)
			StopMultiplexer(mux, s.logger, s.spec.Name+": user "+userID)
			StopTransport(tr)
			if sessionCtx.Err() != nil {
				return
			}
			if !waitRetry() {
				return
			}
		}
	}()
}

func (s *Server) WalkLayers() []transport.Layer {
	s.mu.Lock()
	sessions := make([]*userSession, 0, len(s.sessions))
	for _, session := range s.sessions {
		sessions = append(sessions, session)
	}
	s.mu.Unlock()

	var appSent, appRecv, wireSent, wireRecv int64
	pipes := make([]transport.Layer, 0, len(sessions))
	for _, session := range sessions {
		mux := session.currentMux()
		tel, ok := mux.(transport.Telemetry)
		if !ok {
			continue
		}
		for _, layer := range tel.WalkLayers() {
			switch layer.Kind {
			case "mux":
				appSent += layer.Snapshot.UsefulSent
				appRecv += layer.Snapshot.UsefulRecv
				wireSent += layer.Snapshot.NetworkSent
				wireRecv += layer.Snapshot.NetworkRecv
			case "pipe":
				if layer.Name == "" {
					layer.Name = session.userID
				}
				layer.Type = s.spec.Name
				pipes = append(pipes, layer)
			}
		}
	}

	out := make([]transport.Layer, 0, len(pipes)+1)
	out = append(out, transport.Layer{
		Kind: "mux", Type: s.spec.Name,
		Snapshot: transport.Snapshot{
			UsefulSent:  appSent,
			UsefulRecv:  appRecv,
			NetworkSent: wireSent,
			NetworkRecv: wireRecv,
			Timestamp:   time.Now(),
		},
	})
	return append(out, pipes...)
}

func (s *Server) SessionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sessions)
}

func (s *Server) SetRetry(d time.Duration) {
	if d <= 0 {
		d = DefaultRetry
	}
	s.mu.Lock()
	s.spec.Retry = d
	s.mu.Unlock()
}

func (s *Server) Retry() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spec.Retry
}

func (s *Server) SessionMux(userID string) multiplexing.StreamMultiplexer {
	s.mu.Lock()
	session := s.sessions[userID]
	s.mu.Unlock()
	if session == nil {
		return nil
	}
	return session.currentMux()
}

func (s *Server) HasSession(userID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.sessions[userID]
	return ok
}

func MultiplexerDone(mux multiplexing.StreamMultiplexer) <-chan struct{} {
	if m, ok := mux.(interface{ Done() <-chan struct{} }); ok {
		return m.Done()
	}
	return nil
}

func StopTransport(tr transport.Transport) {
	if tr == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), DefaultStopTimeout)
	defer cancel()
	_ = tr.Stop(ctx)
}

func StopMultiplexer(mux multiplexing.StreamMultiplexer, logger logging.ContextLogger, prefix string) {
	if mux == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), DefaultStopTimeout)
	defer cancel()
	if err := mux.Stop(ctx); err != nil && logger != nil {
		logger.Debug(prefix, " mux stop: ", err)
	}
}

func BuildUserRegistry(kind string, specs []auth.UserSpec) (*auth.UserRegistry, error) {
	registry := auth.NewRegistry()
	for _, spec := range specs {
		if err := registry.Upsert(spec); err != nil {
			return nil, fmt.Errorf("%s: user %q: %w", kind, spec.UserID, err)
		}
	}
	return registry, nil
}

var (
	_ app.SessionServer     = (*Server)(nil)
	_ app.AggregableSession = (*Server)(nil)
	_ transport.Telemetry   = (*Server)(nil)
)
