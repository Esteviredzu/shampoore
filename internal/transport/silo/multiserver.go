package silo

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/provider/s3"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/muserserver"
)

func newMultiServer(
	cfg Config,
	logger logging.ContextLogger,
	registry *auth.UserRegistry,
	password string,
	store s3.Store,
	eff app.Values,
) *muserserver.Server {

	var pipes sync.Map

	spec := muserserver.Spec{
		Name:     "silo",
		Registry: registry,
		Password: password,
		Mux: tunnel.Config{
			FlushThreshold: eff.Int("mux_flush_threshold", 12000),
			FlushInterval:  time.Duration(eff.Int("mux_flush_ms", 20)) * time.Millisecond,
			FlushJitter:    time.Duration(eff.Int("mux_flush_jitter_ms", 10)) * time.Millisecond,
			Registry:       registry,
		},

		Key: func(fallback, userID string) (string, error) {
			key, err := auth.NewRegistryPasswordResolver(registry, fallback)(userID)
			if err != nil {
				if strings.TrimSpace(fallback) != "" {
					return fallback, nil
				}
				return "", nil
			}
			if strings.TrimSpace(key) == "" {
				return fallback, nil
			}
			return key, nil
		},
		Dial: func(ctx context.Context, sess muserserver.UserSession) (transport.Transport, error) {
			sessionCfg := cfg
			sessionCfg.UserID = sess.UserID
			sessionCfg.Multiuser = false
			if sessionCfg.TunnelID == "" {
				sessionCfg.TunnelID = "default"
			}

			pipe, err := newPipeWithStore(&sessionCfg, "server", logger, store)
			if err != nil {
				return nil, fmt.Errorf("silo: user %s pipe: %w", sess.UserID, err)
			}
			secured, err := wrapServerPipeForUser(pipe, sess.Key, sess.UserID, sess.ResolvePassword, logger)
			if err != nil {
				_ = pipe.Stop(context.Background())
				return nil, fmt.Errorf("silo: wrapper encryption: %w", err)
			}
			pipes.Store(sess.UserID, pipe)
			return newTransport(secured), nil
		},
		ConfigureMux: func(muxCfg *tunnel.Config, userID string) {

			raw, ok := pipes.Load(userID)
			if !ok {
				return
			}
			pipe, _ := raw.(*Pipe)
			if pipe == nil {
				return
			}
			muxCfg.OnRemoteEpochChange = func(uint32, uint32) {
				pipe.ResetReadHead()
				go func() {
					purgeCtx, purgeCancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer purgeCancel()
					pipe.PurgeWritePrefix(purgeCtx)
				}()
			}
		},
		Describe: func(userID string) string {
			return "prefix=" + UserPrefix(cfg.TunnelID, userID)
		},
	}
	return muserserver.New(spec, logger)
}

func resolverKey(registry *auth.UserRegistry) func(password, userID string) (string, error) {
	return func(password, userID string) (string, error) {
		return auth.NewRegistryPasswordResolver(registry, password)(userID)
	}
}

func buildUserRegistry(specs []auth.UserSpec) (*auth.UserRegistry, error) {
	return muserserver.BuildUserRegistry("silo", specs)
}
