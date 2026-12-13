package livekit_datachannel

import (
	"context"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/logging"
)

func RegisterClientBuilders() {
	app.MustRegisterBuilder(kind, app.RoleClient, func(
		ctx context.Context,
		s *app.Settings,
		role string,
		logger logging.ContextLogger,
		eff app.Values,
	) (*app.BuildResult, error) {
		cfg, err := resolveBuild(s)
		if err != nil {
			return nil, err
		}
		return buildClient(ctx, s, cfg, logger, eff)
	})
}

func RegisterServerBuilders() {
	app.MustRegisterBuilder(kind, app.RoleServer, func(
		ctx context.Context,
		s *app.Settings,
		role string,
		logger logging.ContextLogger,
		eff app.Values,
	) (*app.BuildResult, error) {
		cfg, err := resolveBuild(s)
		if err != nil {
			return nil, err
		}
		return buildServer(ctx, s, cfg, logger, eff)
	})
}
