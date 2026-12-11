package raw_ws

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/muserserver"
)

func roomForUser(room, userID string) string {
	room = strings.TrimSpace(room)
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return room
	}
	return room + "-" + userID
}

func buildUserRegistry(specs []auth.UserSpec) (*auth.UserRegistry, error) {
	return muserserver.BuildUserRegistry("raw_ws", specs)
}

func newMultiServer(
	cfg Config,
	logger logging.ContextLogger,
	registry *auth.UserRegistry,
	eff app.Values,
) *muserserver.Server {
	return muserserver.New(muserserver.Spec{
		Name:     "raw_ws",
		Registry: registry,
		Mux: tunnel.Config{
			FlushThreshold: eff.Int("mux_flush_threshold", 12000),
			FlushInterval:  time.Duration(eff.Int("mux_flush_ms", 20)) * time.Millisecond,
			FlushJitter:    time.Duration(eff.Int("mux_flush_jitter_ms", 10)) * time.Millisecond,
			Registry:       registry,
		},
		Key: resolverKey(registry),
		Dial: func(ctx context.Context, sess muserserver.UserSession) (transport.Transport, error) {
			sessionCfg := cfg
			sessionCfg.UserID = sess.UserID
			sessionCfg.Multiuser = false

			tr := newTransport(sessionCfg, logger)
			if tr == nil {
				return nil, fmt.Errorf("raw_ws: no transport")
			}
			secured, err := security.WrapServerTransport(tr, security.ServerWrapOptions{
				Password:         sess.Key,
				UserID:           sess.UserID,
				ResolvePassword:  sess.ResolvePassword,
				RequireHandshake: true,
			}, logger)
			if err != nil {
				muserserver.StopTransport(tr)
				return nil, fmt.Errorf("raw_ws: wrap encryption: %w", err)
			}
			return secured, nil
		},
		Describe: func(userID string) string {
			return "room=" + roomForUser(cfg.Room, userID)
		},
	}, logger)
}

func resolverKey(registry *auth.UserRegistry) func(password, userID string) (string, error) {
	return func(password, userID string) (string, error) {
		return auth.NewRegistryPasswordResolver(registry, password)(userID)
	}
}
