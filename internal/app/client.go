package app

import (
	"context"
	"errors"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type ClientOptions struct {
	OnSessionError func(error)

	IdleController *idle.Controller
}

type ClientOption func(*ClientOptions)

func WithSessionError(fn func(error)) ClientOption {
	return func(o *ClientOptions) {
		o.OnSessionError = fn
	}
}

func WithIdleController(c *idle.Controller) ClientOption {
	return func(o *ClientOptions) {
		o.IdleController = c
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

	ctl := cfg.IdleController
	if ctl == nil {
		ctl = idle.New()
	}
	idle.Install(ctl)

	rt, err := BuildRuntime(ctx, s, "client", logger)
	if err != nil {
		idle.Uninstall(ctl)
		return nil, nil, err
	}
	rt.Idle = ctl
	if rt.NewMux == nil && rt.StreamMux == nil {
		muxCfg := tunnel.Config{
			FlushThreshold: rt.MuxConfig.FlushThreshold,
			FlushInterval:  time.Duration(rt.MuxConfig.FlushMs) * time.Millisecond,
			FlushJitter:    time.Duration(rt.MuxConfig.FlushJitterMs) * time.Millisecond,
			UserID:         rt.MuxConfig.UserID,
			ExitNodeID:     rt.MuxConfig.ExitNodeID,
			OnSessionError: cfg.OnSessionError,
			Idle:           ctl,
		}
		mux := tunnel.New(rt.Transport, logger, muxCfg)
		rt.StreamMux = mux
		rt.NewMux = func() multiplexing.StreamMultiplexer {
			return tunnel.New(rt.Transport, logger, muxCfg)
		}
	}
	rt.attachIdleTelemetry()

	transport.ResetPools(rt.Transport)
	return rt, rt.StreamMux, nil
}

func (r *Runtime) attachIdleTelemetry() {
	if r == nil || r.StreamMux == nil {
		return
	}
	tel, ok := r.StreamMux.(transport.Telemetry)
	if !ok {
		return
	}
	r.SetIdleTelemetry(tel.WalkLayers, r.StreamMux)
}

func (r *Runtime) SetStreamMux(mux multiplexing.StreamMultiplexer) {
	if r == nil {
		return
	}
	r.StreamMux = mux
	r.attachIdleTelemetry()
}
