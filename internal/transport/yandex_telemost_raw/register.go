package yandex_telemost_raw

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/channel"
	"github.com/Esteviredzu/shampoore/internal/core/reliability/kcp"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/mode/raw"
	tunnelpkg "github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/provider/telemost"
)

var defaults = app.Values{
	"mux_flush_ms":        10,
	"mux_flush_threshold": 12000,

	"kcp_conv":     0,
	"kcp_mtu":      1200,
	"kcp_window":   128,
	"kcp_nodelay":  1,
	"kcp_interval": 5,
	"kcp_resend":   2,
	"kcp_nc":       true,

	"fec_enabled":       false,
	"fec_data_shards":   10,
	"fec_parity_shards": 3,

	"raw_frame_size": 9000,
	"raw_fps":        60,
	"raw_copies":     2,
	"raw_gop":        30,
}

func init() {
	err := app.RegisterDescriptor(app.Descriptor{
		Kind:        "yandex_telemost_raw",
		DisplayName: "Telemost Raw",
		Description: "Yandex Telemost with raw VP8 tunnel",
		Fields: []app.Field{
			{
				Key:         "conference_link",
				Label:       "Ссылка на встречу",
				Type:        app.FieldTypeText,
				Required:    true,
				Placeholder: "https://telemost.yandex.ru/j/...",
				Hint:        "Conference URL or its ID",
			},
			{
				Key:         "utls_profile",
				Label:       "uTLS Profile",
				Type:        app.FieldTypeText,
				Required:    false,
				Advanced:    true,
				Options:     utlsdial.SupportedProfiles(),
				Placeholder: "chrome",
				Hint:        "chrome (default), firefox, safari, edge",
			},
			{
				Key:      "multiuser",
				Label:    "Multiuser server",
				Type:     app.FieldTypeBool,
				Required: false,
				Internal: true,
				Role:     app.RoleMultiuser,
				Hint:     "Server only: authorize every user through the registry (set by the panel)",
			},
			{
				Key:      "namespace",
				Label:    "Namespace",
				Type:     app.FieldTypeText,
				Required: false,
				Internal: true,
				Role:     app.RoleNamespace,
				Hint:     "Server-managed channel namespace (route-<id> / route-<parent>-<child>)",
			},
		},
		Defaults: defaults,
		Caps: app.Capabilities{
			Client:    app.ClientConfigFunc(buildSubscriptionConfig),
			Server:    app.ServerConfigAdapter{ExitFn: buildServerConfig, SubflowFn: buildServerConfig},
			Multiuser: app.MultiuserConfig{},
		},
		DecodeURL: telemost.DecodeURL,
		EncodeURL: telemost.EncodeURL,
		Validate:  validate,
		Build:     build,

		NormalizeRouteTransport: normalizeRouteTransport,
		ClientTransport:         clientTransport,
		ChannelKey:              telemost.ConferenceKey,
	})
	if err != nil {
		panic(err)
	}
}

type MediaRuntime struct {
	Media             channel.MediaChannel
	Provider          app.Provider
	BypassHosts       []string
	ConnectedIPs      func() []string
	SetTransportReset func(func())
	Stop              func(context.Context) error
}

var newMediaRuntime = func(ctx context.Context, cfg telemost.Config, logger logging.ContextLogger) (*MediaRuntime, error) {
	boot, err := telemost.Bootstrap(ctx, &cfg)
	if err != nil {
		return nil, err
	}
	providerPipe := telemost.NewPipe(&cfg, boot, logger)
	if err := providerPipe.Start(ctx); err != nil {
		_ = providerPipe.Stop(ctx)
		return nil, fmt.Errorf("yandex_telemost_raw: signaling start: %w", err)
	}
	tunnel := providerPipe.Tunnel()
	if tunnel == nil {
		_ = providerPipe.Stop(ctx)
		return nil, errors.New("yandex_telemost_raw: tunnel not created")
	}
	return &MediaRuntime{
		Media:             tunnel,
		Provider:          providerPipe,
		BypassHosts:       providerPipe.BypassHosts(),
		ConnectedIPs:      providerPipe.ConnectedIPs,
		SetTransportReset: providerPipe.SetTransportResetFunc,
		Stop:              func(ctx context.Context) error { return providerPipe.Stop(ctx) },
	}, nil
}

func build(
	ctx context.Context,
	s *app.Settings,
	role string,
	logger logging.ContextLogger,
	eff app.Values,
) (*app.BuildResult, error) {
	cfg := telemost.DefaultConfig()
	if data := s.TransportData(); len(data) > 0 {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return nil, err
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	runtime, err := newMediaRuntime(ctx, cfg, logger)
	if err != nil {
		return nil, err
	}
	stopMedia := func() { _ = runtime.Stop(context.Background()) }

	rawCfg := raw.Config{
		FrameSize: eff.Int("raw_frame_size", 9000),
		FPS:       eff.Int("raw_fps", 60),
		Copies:    eff.Int("raw_copies", 2),
		GOP:       eff.Int("raw_gop", 30),
	}
	rawPipe := raw.New(runtime.Media, rawCfg, logger)
	if err := rawPipe.Start(ctx); err != nil {
		stopMedia()
		return nil, err
	}

	conv := uint32(eff.Int("kcp_conv", 0))
	if conv == 0 {
		conv = telemost.KCPConv(cfg.EffectiveConferenceLink(), cfg.Namespace)
	}

	var registry *auth.UserRegistry
	if role == "server" {
		registry, err = buildUserRegistry(cfg.Users)
		if err != nil {
			_ = rawPipe.Stop(ctx)
			stopMedia()
			return nil, err
		}
	}

	kcpCfg := kcp.Config{
		Conv:     conv,
		MTU:      eff.Int("kcp_mtu", 1200),
		Window:   eff.Int("kcp_window", 128),
		NoDelay:  eff.Int("kcp_nodelay", 1),
		Interval: eff.Int("kcp_interval", 5),
		Resend:   eff.Int("kcp_resend", 2),
		NC:       eff.Bool("kcp_nc", true),

		FECEnabled:      eff.Bool("fec_enabled", false),
		FECDataShards:   eff.Int("fec_data_shards", 10),
		FECParityShards: eff.Int("fec_parity_shards", 3),

		EncryptionPassword: s.EncryptionPassword,
		Role:               role,
		UserID:             s.UserID,
		PasswordResolver:   passwordResolverForRole(role, registry, s.EncryptionPassword),
	}
	inner, err := kcp.NewSession(rawPipe, logger, kcpCfg)
	if err != nil {
		_ = rawPipe.Stop(ctx)
		stopMedia()
		return nil, err
	}

	runtime.SetTransportReset(func() {
		logger.Info("yandex_telemost_raw: remote reconnect detected, resetting KCP session")
		if resetter, ok := interface{}(inner).(interface{ Reset() error }); ok {
			if err := resetter.Reset(); err != nil {
				logger.Warn("yandex_telemost_raw: KCP reset failed: ", err)
			}
		}
	})

	if err := inner.Start(ctx); err != nil {
		_ = rawPipe.Stop(ctx)
		stopMedia()
		return nil, err
	}

	logger.Info("yandex_telemost_raw: ready (mtu=", kcpCfg.MTU, " conv=", conv,
		" window=", kcpCfg.Window, " copies=", rawCfg.Copies,
		" frame_size=", rawCfg.FrameSize, ")")

	if role == "server" {
		srv := app.NewSingleSessionServer(inner, logger, tunnelpkg.Config{
			FlushThreshold: eff.Int("mux_flush_threshold", 12000),
			FlushInterval:  time.Duration(eff.Int("mux_flush_ms", 20)) * time.Millisecond,
			FlushJitter:    time.Duration(eff.Int("mux_flush_jitter_ms", 10)) * time.Millisecond,
			Registry:       registry,
			ExitNodeID:     s.ExitNodeID,
		}, registry, userIDs(cfg.Users))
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

func normalizeRouteTransport(raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("yandex_telemost_raw: normalize route transport: %w", err)
	}
	if link, ok := obj["conference_link"].(string); ok && strings.TrimSpace(link) != "" {
		obj["conference_link"] = telemost.NormalizeConferenceLink(link)
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("yandex_telemost_raw: encode route transport: %w", err)
	}
	return out, nil
}

func clientTransport(raw json.RawMessage) (json.RawMessage, error) {
	cfg := telemost.DefaultConfig()
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("yandex_telemost_raw: client transport: %w", err)
		}
	}
	out := map[string]any{}
	if link := cfg.EffectiveConferenceLink(); strings.TrimSpace(link) != "" {
		out["conference_link"] = telemost.NormalizeConferenceLink(link)
	}
	if namespace := strings.TrimSpace(cfg.Namespace); namespace != "" {
		out["namespace"] = namespace
	}
	if profile := strings.TrimSpace(cfg.UTLSProfile); profile != "" {
		out["utls_profile"] = profile
	}
	return json.Marshal(out)
}

func validate(raw json.RawMessage) error {
	cfg := telemost.DefaultConfig()
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return err
		}
	}
	return cfg.Validate()
}

func buildUserRegistry(specs []auth.UserSpec) (*auth.UserRegistry, error) {
	registry := auth.NewRegistry()
	if err := registry.Replace(specs); err != nil {
		return nil, fmt.Errorf("yandex_telemost_raw: users: %w", err)
	}
	return registry, nil
}

func userIDs(specs []auth.UserSpec) []string {
	out := make([]string, 0, len(specs))
	for _, spec := range specs {
		out = append(out, spec.UserID)
	}
	return out
}

func passwordResolverForRole(role string, registry *auth.UserRegistry, fallback string) func(string) (string, error) {
	if role != "server" {
		return nil
	}
	return auth.NewRegistryPasswordResolver(registry, fallback)
}

func routeConfig(p app.RouteParams, server bool) (app.Settings, error) {
	cfg := telemost.DefaultConfig()
	if len(p.Transport) > 0 {
		if err := json.Unmarshal(p.Transport, &cfg); err != nil {
			return app.Settings{}, fmt.Errorf("yandex_telemost_raw: decode route transport: %w", err)
		}
	}

	cfg.Namespace = p.Namespace()
	if err := cfg.Validate(); err != nil {
		return app.Settings{}, err
	}
	if server {
		cfg.Multiuser = true
		cfg.Users = []auth.UserSpec{}
	}
	raw, err := app.MarshalTransportOptions(cfg, server)
	if err != nil {
		return app.Settings{}, err
	}
	out := app.Settings{
		Name:               p.RouteName,
		Type:               "yandex_telemost_raw",
		Transport:          raw,
		ExitNodeID:         p.ExitNodeID,
		EncryptionPassword: p.EncryptionPassword,
	}
	if !server {
		out.UserID = p.UserID
	}
	return out, nil
}

func buildSubscriptionConfig(p app.RouteParams) (app.Settings, error) {
	return routeConfig(p, false)
}

func buildServerConfig(p app.RouteParams) (app.Settings, error) {
	return routeConfig(p, true)
}
