package yandex_telemost_raw

import (
	"context"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/meet"
)

type meetBuilder func(context.Context, meet.BuildOptions) (*app.BuildResult, error)

func buildForRole(
	ctx context.Context,
	s *app.Settings,
	logger logging.ContextLogger,
	eff app.Values,
	build meetBuilder,
) (*app.BuildResult, error) {
	return build(ctx, buildOptions(s, logger, eff))
}

func RegisterClientBuilders() {
	app.MustRegisterBuilder(kind, app.RoleClient, func(
		ctx context.Context,
		s *app.Settings,
		role string,
		logger logging.ContextLogger,
		eff app.Values,
	) (*app.BuildResult, error) {
		return buildForRole(ctx, s, logger, eff, meet.BuildClient)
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
		return buildForRole(ctx, s, logger, eff, meet.BuildServer)
	})
}
