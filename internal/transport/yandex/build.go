package yandex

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
		return buildClient(ctx, s, logger, eff)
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
		return buildServer(ctx, s, logger, eff)
	})
}
