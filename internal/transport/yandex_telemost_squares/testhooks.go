package yandex_telemost_squares

import (
	"context"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/provider/telemost"
)

func SetMediaRuntimeForTest(fn func(context.Context, telemost.Config, logging.ContextLogger) (*MediaRuntime, error)) (restore func()) {
	previous := newMediaRuntime
	if fn != nil {
		newMediaRuntime = fn
	}
	return func() {
		newMediaRuntime = previous
	}
}
