package app

import (
	"context"
	"errors"
	"time"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
)

type ClientOptions struct {
	OnSessionError func(error)
}

type ClientOption func(*ClientOptions)

func WithSessionError(fn func(error)) ClientOption {
	return func(o *ClientOptions) {
		o.OnSessionError = fn
	}
}

func BuildClient(
	ctx context.Context,
	s *Settings,
	logger logging.ContextLogger,
	opts ...ClientOption,
) (*Runtime, multiplexing.StreamMultiplexer, error) {
	if s == nil {
		return nil, nil, errors.New("app: client settings are nil")
	}
	var cfg ClientOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	rt, err := BuildRuntime(ctx, s, "client", logger)
	if err != nil {
		return nil, nil, err
	}
	if rt.StreamMux != nil {
		return rt, rt.StreamMux, nil
	}
	muxCfg := tunnel.Config{
		FlushThreshold: rt.MuxConfig.FlushThreshold,
		FlushInterval:  time.Duration(rt.MuxConfig.FlushMs) * time.Millisecond,
		FlushJitter:    time.Duration(rt.MuxConfig.FlushJitterMs) * time.Millisecond,
		UserID:         rt.MuxConfig.UserID,
		ExitNodeID:     rt.MuxConfig.ExitNodeID,
		OnSessionError: cfg.OnSessionError,
	}
	return rt, tunnel.New(rt.Transport, logger, muxCfg), nil
}
