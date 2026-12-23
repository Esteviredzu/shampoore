package vks3

import (
	"context"
	"sync/atomic"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/provider/s3"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type pipeTransport struct {
	pipe           transport.Pipe
	bytesAcked     atomic.Int64
	bytesDelivered atomic.Int64
}

func newTransport(p transport.Pipe) *pipeTransport {
	return &pipeTransport{pipe: p}
}

func (t *pipeTransport) Start(ctx context.Context) error { return t.pipe.Start(ctx) }
func (t *pipeTransport) Stop(ctx context.Context) error  { return t.pipe.Stop(ctx) }

func (t *pipeTransport) Send(ctx context.Context, data []byte) error {
	if err := t.pipe.SendMessage(ctx, data, ""); err != nil {
		return err
	}
	t.bytesAcked.Add(int64(len(data)))
	return nil
}

func (t *pipeTransport) Receive(ctx context.Context) ([]byte, error) {
	data, err := t.pipe.ReceiveMessage(ctx)
	if err == nil {
		t.bytesDelivered.Add(int64(len(data)))
	}
	return data, err
}

func (t *pipeTransport) Degraded() bool {
	if d, ok := t.pipe.(interface{ Degraded() bool }); ok {
		return d.Degraded()
	}
	return false
}

func (t *pipeTransport) SelfHealing() bool { return true }

func (t *pipeTransport) MaxMessageSize() int   { return t.pipe.MaxMessageSize() }
func (t *pipeTransport) BytesDelivered() int64 { return t.bytesDelivered.Load() }
func (t *pipeTransport) BytesAcked() int64     { return t.bytesAcked.Load() }

func (t *pipeTransport) Authenticated() bool {
	if a, ok := t.pipe.(interface{ Authenticated() bool }); ok {
		return a.Authenticated()
	}
	return false
}

func (t *pipeTransport) WalkLayers() []transport.Layer {
	if tw, ok := t.pipe.(transport.Telemetry); ok {
		return tw.WalkLayers()
	}
	return nil
}

func (t *pipeTransport) SetIdleController(c *idle.Controller) {
	if n, ok := t.pipe.(interface{ SetIdleController(*idle.Controller) }); ok {
		n.SetIdleController(c)
	}
}

func (t *pipeTransport) NotifyNetworkChanged() {
	if n, ok := t.pipe.(interface{ NotifyNetworkChanged() }); ok {
		n.NotifyNetworkChanged()
	}
}

func (t *pipeTransport) ResetPools() {
	if r, ok := t.pipe.(transport.PoolResetter); ok {
		r.ResetPools()
	}
}

var _ transport.Transport = (*pipeTransport)(nil)
var _ transport.Telemetry = (*pipeTransport)(nil)

func NewPipe(cfg *Config, role string, logger logging.ContextLogger) (*s3.Pipe, error) {
	return newPipeWithStore(cfg, role, logger, nil)
}

func newPipeWithStore(cfg *Config, role string, logger logging.ContextLogger, store s3.Store) (*s3.Pipe, error) {
	engineCfg := engineConfig(cfg)
	write, read := s3.BuildPrefixes(cfg.TunnelID, cfg.UserID, role)
	return s3.New(s3.Options{
		Config:      engineCfg,
		Profile:     Profile(),
		Role:        role,
		WritePrefix: write,
		ReadPrefix:  read,
		SessionID:   cfg.TunnelID,
		Logger:      logger,
		Store:       store,
	})
}

func RegisterClientBuilders() {
	app.MustRegisterBuilder(kind, app.RoleClient, func(
		ctx context.Context,
		s *app.Settings,
		role string,
		logger logging.ContextLogger,
		eff app.Values,
	) (*app.BuildResult, error) {
		cfg, password, bypass, err := resolveBuild(ctx, s, logger)
		if err != nil {
			return nil, err
		}
		return buildClient(ctx, s, cfg, password, logger, bypass)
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
		cfg, password, bypass, err := resolveBuild(ctx, s, logger)
		if err != nil {
			return nil, err
		}
		return buildServer(ctx, s, cfg, password, logger, eff, bypass)
	})
}
