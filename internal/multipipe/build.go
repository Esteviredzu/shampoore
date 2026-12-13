package multipipe

import (
	"context"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/logging"
)

func init() {
	app.MustRegisterBuilder(multiKind, app.RoleClient, wrapBuild(app.RoleClient))
	app.MustRegisterBuilder(multiKind, app.RoleServer, wrapBuild(app.RoleServer))
}

func wrapBuild(role string) app.Builder {
	return func(
		ctx context.Context,
		s *app.Settings,
		_ string,
		logger logging.ContextLogger,
		eff app.Values,
	) (*app.BuildResult, error) {
		return build(ctx, s, role, logger, eff)
	}
}
