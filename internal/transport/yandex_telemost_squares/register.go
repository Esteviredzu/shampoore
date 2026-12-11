package yandex_telemost_squares

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/channel"
	"github.com/Esteviredzu/shampoore/internal/core/framing"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/provider/telemost"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/meet"
)

var defaults = app.Values{
	"mux_flush_ms":        10,
	"mux_flush_threshold": 4000,

	"kcp_conv":     0,
	"kcp_mtu":      390,
	"kcp_window":   256,
	"kcp_nodelay":  1,
	"kcp_interval": 5,
	"kcp_resend":   2,
	"kcp_nc":       true,

	"fec_enabled":       false,
	"fec_data_shards":   10,
	"fec_parity_shards": 3,

	"squares_bits_per_cell": 4,
	"squares_cell_size":     16,
	"squares_cols":          120,
	"squares_rows":          80,
	"squares_fps":           45,
	"squares_bitrate":       "4000K",
	"squares_copies":        1,
}

const kind = "yandex_telemost_squares"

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
		DisplayName: "Telemost Squares",
		Engine:      "meet",
		Description: "Yandex Telemost with framing",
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
	palette, err := framing.NewPalette(eff.Int("squares_bits_per_cell", 0))
	if err != nil {
		return nil, fmt.Errorf("%s: palette: %w", kind, err)
	}
	cellSize := eff.Int("squares_cell_size", 0)
	cols := eff.Int("squares_cols", 0)
	rows := eff.Int("squares_rows", 0)
	fps := eff.Int("squares_fps", 0)
	bitrate := eff.String("squares_bitrate", "")
	copies := eff.Int("squares_copies", 0)

	grid := framing.Grid{CellSize: cellSize, Cols: cols, Rows: rows}
	width, height, _, _, _, err := grid.DeriveLayout(palette)
	if err != nil {
		return nil, err
	}

	return meet.Build(ctx, meet.BuildOptions{
		Kind:     kind,
		Settings: s,
		Role:     role,
		Logger:   logger,
		Eff:      eff,
		Runtime:  newMediaRuntime,
		Carrier: func(media channel.MediaChannel, logger logging.ContextLogger) (transport.Pipe, error) {
			pipe, err := framing.NewPipe(media, framing.Config{
				Width:    width,
				Height:   height,
				Cols:     cols,
				Rows:     rows,
				CellSize: cellSize,
				FPS:      fps,
				Bitrate:  bitrate,
				Copies:   copies,
			}, palette)
			if err != nil {
				return nil, err
			}
			return pipe, nil
		},
		Mux: meet.DefaultMux(eff, 4000),
		KCP: meet.KCPDefaults{
			MTU:      390,
			Window:   256,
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
