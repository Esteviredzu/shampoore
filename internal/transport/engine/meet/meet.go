package meet

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/channel"
	"github.com/Esteviredzu/shampoore/internal/core/reliability/kcp"
	"github.com/Esteviredzu/shampoore/internal/logging"
	tunnelpkg "github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/provider/telemost"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type Carrier func(media channel.MediaChannel, logger logging.ContextLogger) (transport.Pipe, error)

type KCPDefaults struct {
	Conv     int
	MTU      int
	Window   int
	NoDelay  int
	Interval int
	Resend   int
	NC       bool

	FECEnabled      bool
	FECDataShards   int
	FECParityShards int
}

type Runtime struct {
	Media             channel.MediaChannel
	Provider          app.Provider
	BypassHosts       []string
	ConnectedIPs      func() []string
	SetTransportReset func(func())
	Stop              func(context.Context) error
}

type BuildOptions struct {
	Kind string

	Settings *app.Settings

	Role string

	Logger logging.ContextLogger

	Eff app.Values

	Carrier Carrier

	Runtime func(ctx context.Context, cfg telemost.Config, logger logging.ContextLogger) (*Runtime, error)

	Mux tunnelpkg.Config

	KCP KCPDefaults
}

func BuildClient(ctx context.Context, opts BuildOptions) (*app.BuildResult, error) {
	opts.Role = app.RoleClient
	return Build(ctx, opts)
}

func BuildServer(ctx context.Context, opts BuildOptions) (*app.BuildResult, error) {
	opts.Role = app.RoleServer
	return Build(ctx, opts)
}

func Build(ctx context.Context, opts BuildOptions) (*app.BuildResult, error) {
	cfg := telemost.DefaultConfig()
	if data := opts.Settings.TransportData(); len(data) > 0 {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return nil, err
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	runtime, err := opts.Runtime(ctx, cfg, opts.Logger)
	if err != nil {
		return nil, err
	}
	stopMedia := func() { _ = runtime.Stop(context.Background()) }

	carrier, err := opts.Carrier(runtime.Media, opts.Logger)
	if err != nil {
		stopMedia()
		return nil, err
	}
	if err := carrier.Start(ctx); err != nil {
		stopMedia()
		return nil, err
	}

	conv := uint32(opts.Eff.Int("kcp_conv", opts.KCP.Conv))
	if conv == 0 {
		conv = telemost.KCPConv(cfg.EffectiveConferenceLink(), cfg.Namespace)
	}

	var registry *auth.UserRegistry
	if opts.Role == "server" {
		registry, err = BuildUserRegistry(opts.Kind, cfg.Users)
		if err != nil {
			_ = carrier.Stop(ctx)
			stopMedia()
			return nil, err
		}
	}

	kcpCfg := kcp.Config{
		Conv:     conv,
		MTU:      opts.Eff.Int("kcp_mtu", opts.KCP.MTU),
		Window:   opts.Eff.Int("kcp_window", opts.KCP.Window),
		NoDelay:  opts.Eff.Int("kcp_nodelay", opts.KCP.NoDelay),
		Interval: opts.Eff.Int("kcp_interval", opts.KCP.Interval),
		Resend:   opts.Eff.Int("kcp_resend", opts.KCP.Resend),
		NC:       opts.Eff.Bool("kcp_nc", opts.KCP.NC),

		FECEnabled:      opts.Eff.Bool("fec_enabled", opts.KCP.FECEnabled),
		FECDataShards:   opts.Eff.Int("fec_data_shards", opts.KCP.FECDataShards),
		FECParityShards: opts.Eff.Int("fec_parity_shards", opts.KCP.FECParityShards),

		EncryptionPassword: opts.Settings.EncryptionPassword,
		Role:               opts.Role,
		UserID:             opts.Settings.UserID,
		PasswordResolver:   passwordResolverForRole(opts.Role, registry, opts.Settings.EncryptionPassword),
	}
	inner, err := kcp.NewSession(carrier, opts.Logger, kcpCfg)
	if err != nil {
		_ = carrier.Stop(ctx)
		stopMedia()
		return nil, err
	}

	runtime.SetTransportReset(func() {
		opts.Logger.Info(opts.Kind + ": remote reconnect detected, resetting KCP session")
		if resetter, ok := interface{}(inner).(interface{ Reset() error }); ok {
			if err := resetter.Reset(); err != nil {
				opts.Logger.Warn(opts.Kind+": KCP reset failed: ", err)
			}
		}
	})

	if err := inner.Start(ctx); err != nil {
		_ = carrier.Stop(ctx)
		stopMedia()
		return nil, err
	}

	opts.Logger.Info(opts.Kind+": ready (mtu=", kcpCfg.MTU, " conv=", conv,
		" window=", kcpCfg.Window, ")")

	if opts.Role == "server" {
		mux := opts.Mux
		mux.Registry = registry
		mux.ExitNodeID = opts.Settings.ExitNodeID
		srv := app.NewSingleSessionServer(inner, opts.Logger, mux, registry, userIDs(cfg.Users))
		return &app.BuildResult{
			SessionServer: srv,
			UserRegistry:  registry,
			Provider:      runtime.Provider,
			BypassHosts:   runtime.BypassHosts,
			ConnectedIPs:  runtime.ConnectedIPs,
		}, nil
	}

	return &app.BuildResult{
		Transport:    inner,
		Provider:     runtime.Provider,
		BypassHosts:  runtime.BypassHosts,
		ConnectedIPs: runtime.ConnectedIPs,
	}, nil
}

func DefaultRuntime(ctx context.Context, cfg telemost.Config, logger logging.ContextLogger) (*Runtime, error) {
	boot, err := telemost.Bootstrap(ctx, &cfg)
	if err != nil {
		return nil, err
	}
	providerPipe := telemost.NewPipe(&cfg, boot, logger)
	if err := providerPipe.Start(ctx); err != nil {
		_ = providerPipe.Stop(ctx)
		return nil, fmt.Errorf("meet: signaling start: %w", err)
	}
	tunnel := providerPipe.Tunnel()
	if tunnel == nil {
		_ = providerPipe.Stop(ctx)
		return nil, fmt.Errorf("meet: tunnel not created")
	}
	return &Runtime{
		Media:             tunnel,
		Provider:          providerPipe,
		BypassHosts:       providerPipe.BypassHosts(),
		ConnectedIPs:      providerPipe.ConnectedIPs,
		SetTransportReset: providerPipe.SetTransportResetFunc,
		Stop:              func(ctx context.Context) error { return providerPipe.Stop(ctx) },
	}, nil
}

func BuildUserRegistry(kind string, specs []auth.UserSpec) (*auth.UserRegistry, error) {
	registry := auth.NewRegistry()
	if err := registry.Replace(specs); err != nil {
		return nil, fmt.Errorf("%s: users: %w", kind, err)
	}
	return registry, nil
}

func UserIDs(specs []auth.UserSpec) []string {
	out := make([]string, 0, len(specs))
	for _, spec := range specs {
		out = append(out, spec.UserID)
	}
	return out
}

func DefaultMux(eff app.Values, flushThreshold int) tunnelpkg.Config {
	return tunnelpkg.Config{
		FlushThreshold: eff.Int("mux_flush_threshold", flushThreshold),
		FlushInterval:  time.Duration(eff.Int("mux_flush_ms", 20)) * time.Millisecond,
		FlushJitter:    time.Duration(eff.Int("mux_flush_jitter_ms", 10)) * time.Millisecond,
	}
}

func NormalizeConferenceLink(raw map[string]any) {
	if link, ok := raw["conference_link"].(string); ok && strings.TrimSpace(link) != "" {
		raw["conference_link"] = telemost.NormalizeConferenceLink(link)
	}
}

func passwordResolverForRole(role string, registry *auth.UserRegistry, fallback string) func(string) (string, error) {
	if role != "server" {
		return nil
	}
	return auth.NewRegistryPasswordResolver(registry, fallback)
}

func userIDs(specs []auth.UserSpec) []string { return UserIDs(specs) }
