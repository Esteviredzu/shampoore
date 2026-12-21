package mimic

import (
	"context"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/logging"
)

func RegisterClientBuilders(specs ...Spec) {
	for _, spec := range specs {
		spec := spec
		app.MustRegisterBuilder(spec.Kind, app.RoleClient, func(
			ctx context.Context,
			settings *app.Settings,
			role string,
			logger logging.ContextLogger,
			eff app.Values,
		) (*app.BuildResult, error) {
			return spec.buildClient(ctx, settings, logger)
		})
	}
}

func RegisterServerBuilders(specs ...Spec) {
	for _, spec := range specs {
		spec := spec
		app.MustRegisterBuilder(spec.Kind, app.RoleServer, func(
			ctx context.Context,
			settings *app.Settings,
			role string,
			logger logging.ContextLogger,
			eff app.Values,
		) (*app.BuildResult, error) {
			return spec.buildServer(ctx, settings, logger, eff)
		})
	}
}
