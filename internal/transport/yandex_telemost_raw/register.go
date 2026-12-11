package yandex_telemost_raw

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/channel"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/mode/raw"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/provider/telemost"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/meet"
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

const kind = "yandex_telemost_raw"

func init() {
	if err := app.RegisterEngine(app.EngineDescriptor{
		Kind:        "meet",
		DisplayName: "Conference media",
		Description: "Video-conference participant carrying a data payload inside media frames",
	}); err != nil {
		panic(err)
	}
	err := app.RegisterDescriptor(app.Descriptor{
		Kind:        kind,
		DisplayName: "Telemost Raw",
		Engine:      "meet",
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

type MediaRuntime = meet.Runtime

var newMediaRuntime = meet.DefaultRuntime

func build(
	ctx context.Context,
	s *app.Settings,
	role string,
	logger logging.ContextLogger,
	eff app.Values,
) (*app.BuildResult, error) {
	return meet.Build(ctx, meet.BuildOptions{
		Kind:     kind,
		Settings: s,
		Role:     role,
		Logger:   logger,
		Eff:      eff,
		Runtime:  newMediaRuntime,
		Carrier: func(media channel.MediaChannel, logger logging.ContextLogger) (transport.Pipe, error) {
			return raw.New(media, raw.Config{
				FrameSize: eff.Int("raw_frame_size", 9000),
				FPS:       eff.Int("raw_fps", 60),
				Copies:    eff.Int("raw_copies", 2),
				GOP:       eff.Int("raw_gop", 30),
			}, logger), nil
		},
		Mux: meet.DefaultMux(eff, 12000),
		KCP: meet.KCPDefaults{
			MTU:      1200,
			Window:   128,
			NoDelay:  1,
			Interval: 5,
			Resend:   2,
			NC:       true,

			FECEnabled:      false,
			FECDataShards:   10,
			FECParityShards: 3,
		},
	})
}

func normalizeRouteTransport(raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("%s: normalize route transport: %w", kind, err)
	}
	meet.NormalizeConferenceLink(obj)
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("%s: encode route transport: %w", kind, err)
	}
	return out, nil
}

func clientTransport(raw json.RawMessage) (json.RawMessage, error) {
	cfg := telemost.DefaultConfig()
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("%s: client transport: %w", kind, err)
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

func routeConfig(p app.RouteParams, server bool) (app.Settings, error) {
	cfg := telemost.DefaultConfig()
	if len(p.Transport) > 0 {
		if err := json.Unmarshal(p.Transport, &cfg); err != nil {
			return app.Settings{}, fmt.Errorf("%s: decode route transport: %w", kind, err)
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
		Type:               kind,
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
