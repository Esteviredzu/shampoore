package mimic

import (
	"context"
	"fmt"
	"time"

	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/httpstream"
)

const SessionStopTimeout = 5 * time.Second

func BuildUserRegistry(kind string, specs []auth.UserSpec) (*auth.UserRegistry, error) {
	registry := auth.NewRegistry()
	for _, spec := range specs {
		if err := registry.Upsert(spec); err != nil {
			return nil, fmt.Errorf("%s: user %q: %w", kind, spec.UserID, err)
		}
	}
	return registry, nil
}

func (s *Server) effectiveRegistry() *auth.UserRegistry {
	if s.registry == nil || !s.registry.Active() {
		return nil
	}
	return s.registry
}

func (s *Server) handleSession(ctx context.Context, sess *httpstream.Session) error {
	info := sess.Info()
	s.logger.Info(s.spec.Kind+": session started (namespace=", info.Namespace,
		" user=", info.UserID, " sid=", shortSession(info.SessionID), ")")

	var tr transport.Transport = mimicTransport{Transport: sess, kind: s.spec.Kind}
	registry := s.effectiveRegistry()
	var resolver func(string) (string, error)
	requireHandshake := false
	if registry != nil {
		resolver = auth.NewRegistryPasswordResolver(registry, s.password)
		requireHandshake = true
	}
	secured, err := security.WrapServerTransport(tr, security.ServerWrapOptions{
		Password:         s.password,
		UserID:           info.UserID,
		ResolvePassword:  resolver,
		RequireHandshake: requireHandshake,
	}, s.logger)
	if err != nil {
		return fmt.Errorf("%s: wrap session: %w", s.spec.Kind, err)
	}
	tr = secured

	if sink := s.transportSink(); sink != nil {
		release, done := sink(info.UserID, tr)
		if release == nil {
			s.logger.Debug(s.spec.Kind+": session for ", info.UserID,
				" was not accepted by the aggregator")
			return nil
		}
		select {
		case <-ctx.Done():
		case <-done:
		}
		release()
		return nil
	}

	cfg := s.muxCfg
	cfg.UserID = info.UserID
	cfg.ExitNodeID = info.ExitNodeID
	if cfg.ExitNodeID == "" {
		s.mu.Lock()
		cfg.ExitNodeID = s.exitNodeID
		s.mu.Unlock()
	}
	cfg.Registry = s.effectiveRegistry()

	mux := tunnel.New(tr, s.logger, cfg)
	if err := mux.Start(ctx); err != nil {
		return fmt.Errorf("%s: mux start: %w", s.spec.Kind, err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), SessionStopTimeout)
		defer cancel()
		if err := mux.Stop(stopCtx); err != nil {
			s.logger.Debug(s.spec.Kind+": mux stop: ", err)
		}
	}()

	handler := s.sessionHandler()
	if handler == nil {
		<-ctx.Done()
		return ctx.Err()
	}
	return handler(ctx, mux)
}

func shortSession(id string) string {
	if len(id) <= 8 {
		return id
	}
	return id[:8]
}
