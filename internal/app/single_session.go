package app

import (
	"context"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type SingleSessionServer struct {
	tr       transport.Transport
	logger   logging.ContextLogger
	muxCfg   tunnel.Config
	registry *auth.UserRegistry
	userIDs  []string

	mu      sync.Mutex
	handler SessionHandler
	sink    SessionTransportSink
	ctx     context.Context
	cancel  context.CancelFunc
	mux     multiplexing.StreamMultiplexer
	release func()
	done    <-chan struct{}
	started bool
	wg      sync.WaitGroup

	doneCh   chan struct{}
	doneOnce sync.Once
}

func NewSingleSessionServer(
	tr transport.Transport,
	logger logging.ContextLogger,
	cfg tunnel.Config,
	registry *auth.UserRegistry,
	userIDs []string,
) *SingleSessionServer {
	cfg.Registry = registry
	out := make([]string, 0, len(userIDs))
	for _, id := range userIDs {
		if id = normalizeIdentity(id); id != "" {
			out = append(out, id)
		}
	}
	return &SingleSessionServer{
		tr:       tr,
		logger:   logger,
		muxCfg:   cfg,
		registry: registry,
		userIDs:  out,
		doneCh:   make(chan struct{}),
	}
}

func normalizeIdentity(id string) string {
	if normalized, err := auth.NormalizeUserID(id); err == nil {
		return normalized
	}
	return ""
}

func (s *SingleSessionServer) SetSessionHandler(handler SessionHandler) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.handler = handler
	s.mu.Unlock()
}

func (s *SingleSessionServer) SetTransportSink(sink SessionTransportSink) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.sink = sink
	s.mu.Unlock()
}

func (s *SingleSessionServer) Done() <-chan struct{} {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	done := s.doneCh
	s.mu.Unlock()
	return done
}

func (s *SingleSessionServer) signalDone() {
	if s == nil {
		return
	}
	s.mu.Lock()
	ch := s.doneCh
	s.mu.Unlock()
	if ch == nil {
		return
	}
	s.doneOnce.Do(func() { close(ch) })
}

func (s *SingleSessionServer) identity() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.userIDs) > 0 {
		return s.userIDs[0]
	}
	if s.registry != nil {
		for _, spec := range s.registry.ActiveUsers() {
			if id := normalizeIdentity(spec.UserID); id != "" {
				return id
			}
		}
	}
	return "standalone"
}

func (s *SingleSessionServer) Start(ctx context.Context) error {
	if s == nil || s.tr == nil {
		return nil
	}
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.ctx, s.cancel = context.WithCancel(ctx)
	sessionCtx := s.ctx
	cancel := s.cancel
	handler := s.handler
	sink := s.sink
	s.mu.Unlock()

	if sink != nil {
		if err := s.tr.Start(sessionCtx); err != nil {
			cancel()
			s.mu.Lock()
			s.ctx = nil
			s.cancel = nil
			s.mu.Unlock()
			return err
		}
		release, done := sink(s.identity(), s.tr)
		s.mu.Lock()
		s.release = release
		s.done = done
		s.started = true
		s.mu.Unlock()
		return nil
	}

	mux := tunnel.New(s.tr, s.logger, s.muxCfg)
	if err := mux.Start(sessionCtx); err != nil {
		stopCtx, cancel := context.WithTimeout(context.Background(), sessionStopTimeout)
		_ = s.tr.Stop(stopCtx)
		cancel()
		s.mu.Lock()
		s.cancel = nil
		s.mu.Unlock()
		return err
	}
	s.mu.Lock()
	s.mux = mux
	s.started = true
	if handler == nil {
		handler = s.handler
	}
	s.mu.Unlock()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		select {
		case <-mux.Done():
			s.signalDone()
		case <-sessionCtx.Done():
		}
	}()

	if handler != nil {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			err := handler(sessionCtx, mux)
			if sessionCtx.Err() == nil {
				if err != nil {
					s.logger.Warn("single-session: handler: ", err)
				}
				s.signalDone()
			}
		}()
	}
	return nil
}

const sessionStopTimeout = 5 * time.Second

func (s *SingleSessionServer) Stop(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	s.started = false
	cancel := s.cancel
	s.cancel = nil
	release := s.release
	s.release = nil
	mux := s.mux
	s.mux = nil
	tr := s.tr
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if release != nil {
		release()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if mux != nil {
		_ = mux.Stop(ctx)
	}
	if tr != nil {
		_ = tr.Stop(ctx)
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

var _ SessionServer = (*SingleSessionServer)(nil)
var _ AggregableSession = (*SingleSessionServer)(nil)
