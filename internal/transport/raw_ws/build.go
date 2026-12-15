package raw_ws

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
		cfg, wsURL, bypass, err := resolveBuild(ctx, s)
		if err != nil {
			return nil, err
		}
		return buildClient(ctx, s, cfg, wsURL, logger, bypass)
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
		cfg, _, bypass, err := resolveBuild(ctx, s)
		if err != nil {
			return nil, err
		}
		return buildServer(ctx, s, cfg, logger, eff, bypass)
	})
}
