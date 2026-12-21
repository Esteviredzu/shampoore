package livekit_datachannel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/netdial"
	lk "github.com/Esteviredzu/shampoore/internal/provider/livekit"
	"golang.org/x/net/proxy"
)

var defaults = app.Values{
	"mux_flush_ms":        20,
	"mux_flush_threshold": 12000,
}

const (
	kind = "livekit_datachannel"
)

func init() {
	if err := app.RegisterEngine(app.EngineDescriptor{
		Kind:        "rtc",
		DisplayName: "WebRTC datachannel",
		Description: "Reliable ordered SCTP datachannel over a WebRTC room",
	}); err != nil {
		panic(err)
	}
	err := app.RegisterDescriptor(app.Descriptor{
		Kind:        kind,
		DisplayName: "LiveKit",
		Engine:      "rtc",
		Description: "LiveKit Reliable DataChannel",
		Fields: []app.Field{
			{
				Key:         "signal_url",
				Label:       "Домен / Signal URL",
				Type:        app.FieldTypeText,
				Required:    true,
				Placeholder: "https://example.com",
			},
			{
				Key:      "api_key",
				Label:    "API Key",
				Type:     app.FieldTypeText,
				Required: true,
			},
			{
				Key:      "api_secret",
				Label:    "API Secret",
				Type:     app.FieldTypePassword,
				Required: true,
			},
			{
				Key:         "decoy_repo_url",
				Label:       "Сайт-заглушка / Decoy repo URL",
				Type:        app.FieldTypeText,
				Required:    false,
				ServerOnly:  true,
				Role:        app.RoleDecoyRepo,
				Placeholder: "https://github.com/owner/site",
				Hint:        "GitHub repository or .zip archive served as the decoy site; when empty the built-in conferencing portal is deployed",
			},
			{
				Key:         "room",
				Label:       "Room",
				Type:        app.FieldTypeText,
				Required:    false,
				Advanced:    true,
				Default:     "room-1",
				Placeholder: "room-1",
				Hint:        "Room shared by the client and the exit; the default works for a single route",
			},
			{
				Key:         "data_topic",
				Label:       "Data Topic",
				Type:        app.FieldTypeText,
				Advanced:    true,
				Placeholder: "chat",
			},
			{
				Key:      "user_id",
				Label:    "User ID",
				Type:     app.FieldTypeText,
				Required: false,
				Internal: true,
				Role:     app.RoleIdentity,
				Hint:     "Multiuser: joins the personal room <room_prefix>-<user_id>",
			},
			{
				Key:      "multiuser",
				Label:    "Multiuser server",
				Type:     app.FieldTypeBool,
				Required: false,
				Internal: true,
				Role:     app.RoleMultiuser,
				Hint:     "Server only: run one isolated room per active user",
			},
			{
				Key:         "room_prefix",
				Label:       "Room Prefix",
				Type:        app.FieldTypeText,
				Required:    false,
				Advanced:    true,
				Placeholder: "shampoore",
			},
			{
				Key:      "audio_track",
				Label:    "Publish a microphone track",
				Type:     app.FieldTypeBool,
				Required: false,
				Advanced: true,
				Default:  "true",
				Hint:     "publishes a silent Opus track so the participant looks like a browser in the room",
			},
			{
				Key:         "utls_profile",
				Label:       "uTLS Profile",
				Type:        app.FieldTypeText,
				Required:    false,
				Advanced:    true,
				Options:     utlsdial.SupportedProfiles(),
				Placeholder: "chrome",
				Hint:        "chrome (default), random, firefox, safari, ios, edge",
			},
		},
		Defaults:      defaults,
		DomainField:   "signal_url",
		DefaultScheme: "https",
		Caps: app.Capabilities{
			Relay:     relayProvider{},
			Multiuser: app.MultiuserConfig{},
			Secrets: app.SecretProviderFunc(func() []capability.SecretSpec {
				return []capability.SecretSpec{
					{
						Key:       "livekit_api_key",
						Label:     "LiveKit API Key",
						Generator: capability.SecretGenerator{Kind: "hex", Bytes: 8},
						Aliases:   []string{"api_key"},
						Editable:  true,
					},
					{
						Key:       "livekit_api_secret",
						Label:     "LiveKit API Secret",
						Generator: capability.SecretGenerator{Kind: "base64", Bytes: 32},
						Aliases:   []string{"api_secret"},
						Editable:  true,
					},
				}
			}),
		},
		DecodeURL: lk.DecodeURL,
		EncodeURL: lk.EncodeURL,
		Validate:  validate,

		FinalizeRoute: finalizeRoute,

		Aliases:                 []string{"livekit"},
		BuildSubscriptionConfig: buildSubscriptionConfig,
		BuildServerConfig:       buildServerConfig,
		RelayUpstream:           "livekit:7880",
		RelaySecrets:            []string{"livekit_api_key", "livekit_api_secret"},
	})
	if err != nil {
		panic(err)
	}
}

func resolveBuild(s *app.Settings) (lk.Config, error) {
	var cfg lk.Config
	rawTransport := s.TransportData()
	if len(rawTransport) > 0 {
		if err := json.Unmarshal(rawTransport, &cfg); err != nil {
			return cfg, err
		}
	}
	hasRoomPrefix := transportHasKey(rawTransport, "room_prefix")
	if strings.TrimSpace(cfg.UserID) == "" {
		cfg.UserID = strings.TrimSpace(s.UserID)
	}
	if strings.TrimSpace(cfg.ExitNodeID) == "" {
		cfg.ExitNodeID = strings.TrimSpace(s.ExitNodeID)
	}
	cfg.SignalURL = lk.NormalizeSignalURL(cfg.SignalURL)

	if hasRoomPrefix && strings.TrimSpace(cfg.RoomPrefix) != "" && strings.TrimSpace(cfg.UserID) != "" {
		cfg.Room = lk.RoomForUser(cfg.RoomPrefix, cfg.UserID)
	}

	if strings.TrimSpace(s.UserID) == "" && cfg.UserID != "" {
		s.UserID = cfg.UserID
	}
	if strings.TrimSpace(s.ExitNodeID) == "" && cfg.ExitNodeID != "" {
		s.ExitNodeID = cfg.ExitNodeID
	}
	normalizeClientIdentity(&cfg)
	if err := cfg.ValidateForRole(app.RoleClient); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func buildClient(
	ctx context.Context,
	s *app.Settings,
	cfg lk.Config,
	logger logging.ContextLogger,
	eff app.Values,
) (*app.BuildResult, error) {
	logger.Info("livekit_datachannel: signal_url=", cfg.SignalURL,
		" room=", cfg.Room, " user=", cfg.UserID)

	installTURNDialer(cfg.SignalURL)
	provider, err := lk.NewProvider(ctx, cfg, logger)
	if err != nil {
		return nil, err
	}

	pipe, err := security.WrapClientPipe(provider.Pipe(), s.EncryptionPassword, cfg.UserID, logger)
	if err != nil {
		_ = provider.Stop(ctx)
		return nil, fmt.Errorf("livekit_datachannel: wrap encryption: %w", err)
	}
	if strings.TrimSpace(s.EncryptionPassword) != "" {
		logger.Info("livekit_datachannel: XChaCha20-Poly1305 encryption enabled")
	}

	if resetter, ok := pipe.(interface{ ResetSessionIfHandshaken() bool }); ok {
		provider.Pipe().SetPeerResetHandler(func() {
			if resetter.ResetSessionIfHandshaken() {
				logger.Info("livekit_datachannel: peer changed; restarting the secure handshake")
			}
		})
	}

	t := lk.NewTransport(pipe)

	logger.Info("livekit_datachannel: ready (max_msg=", t.MaxMessageSize(),
		" flush_ms=", eff.Int("mux_flush_ms", 20),
		" flush_threshold=", eff.Int("mux_flush_threshold", 12000), ")")

	return &app.BuildResult{
		Transport:    t,
		Provider:     provider,
		BypassHosts:  provider.BypassHosts(),
		ConnectedIPs: provider.ConnectedIPsFunc(),
	}, nil
}

func buildServer(
	ctx context.Context,
	s *app.Settings,
	cfg lk.Config,
	logger logging.ContextLogger,
	eff app.Values,
) (*app.BuildResult, error) {
	installTURNDialer(cfg.SignalURL)
	registry, err := lk.BuildUserRegistry(cfg.Users)
	if err != nil {
		return nil, err
	}
	muxCfg := tunnel.Config{
		FlushThreshold: eff.Int("mux_flush_threshold", 12000),
		FlushInterval:  time.Duration(eff.Int("mux_flush_ms", 5)) * time.Millisecond,
		FlushJitter:    time.Duration(eff.Int("mux_flush_jitter_ms", 10)) * time.Millisecond,
		Registry:       registry,
	}
	srv := lk.NewMultiServer(cfg, logger, registry, muxCfg, s.EncryptionPassword)
	srv.SetExitNodeID(s.ExitNodeID)
	logger.Info("livekit_datachannel: multiuser server ready (signal_url=", cfg.SignalURL,
		" room_prefix=", cfg.RoomPrefix, " users=", len(cfg.Users), ")")
	return &app.BuildResult{
		SessionServer: srv,
		UserRegistry:  registry,
		BypassHosts:   bypassHosts(ctx, cfg.SignalURL),
	}, nil
}

func installTURNDialer(signalURL string) {
	lk.SetICEDialerFactory(func() proxy.Dialer {
		return newTURNRewriteDialer(signalURL, nil)
	})
}

func validate(raw json.RawMessage) error {
	cfg := lk.Config{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return err
		}
	}
	return cfg.Validate()
}

func bypassHosts(ctx context.Context, signalURL string) []string {
	u, err := url.Parse(signalURL)
	if err != nil || u.Hostname() == "" {
		return nil
	}
	host := u.Hostname()
	out := []string{host}
	out = append(out, netdial.ResolveIPv4(ctx, host)...)
	return out
}

func normalizeClientIdentity(cfg *lk.Config) {
	if cfg == nil {
		return
	}
	if strings.TrimSpace(cfg.Identity) == "" && strings.TrimSpace(cfg.UserID) != "" {
		cfg.Identity = cfg.UserID
	}
	identity := strings.TrimSpace(cfg.Identity)
	if identity == "" {
		return
	}
	if normalized, err := auth.NormalizeUserID(identity); err == nil {
		cfg.Identity = normalized
		return
	}
	cfg.Identity = identity
}

func routeRoomPrefix(p app.RouteParams) string {
	if p.RouteID > 0 || strings.TrimSpace(p.RouteName) != "" {
		return p.Namespace()
	}
	return "route"
}

func buildSubscriptionConfig(p app.RouteParams) (app.Settings, error) {
	signalURL := app.NormalizeWSURL(p.Domain)
	if strings.TrimSpace(signalURL) == "" || signalURL == "wss://" {
		return app.Settings{}, errors.New("livekit: signal domain is required")
	}
	cfg := lk.Config{
		SignalURL:  signalURL,
		APIKey:     p.Secret("livekit_api_key"),
		APISecret:  p.Secret("livekit_api_secret"),
		DataTopic:  "chat",
		RoomPrefix: routeRoomPrefix(p),
		UserID:     p.UserID,
		ExitNodeID: p.ExitNodeID,
	}
	userID := strings.TrimSpace(p.UserID)
	if userID == "" {
		return app.Settings{}, errors.New("livekit: user_id is required for multiuser subscription")
	}
	cfg.Room = lk.RoomForUser(cfg.RoomPrefix, userID)
	if err := cfg.ValidateForRole("client"); err != nil {
		return app.Settings{}, err
	}
	return livekitSettings(cfg, p, false)
}

func buildServerConfig(p app.RouteParams) (app.Settings, error) {
	signalURL := app.NormalizeWSURL(p.Domain)
	if strings.TrimSpace(signalURL) == "" || signalURL == "wss://" {
		return app.Settings{}, errors.New("livekit: signal domain is required")
	}
	cfg := lk.Config{
		SignalURL:  signalURL,
		APIKey:     p.Secret("livekit_api_key"),
		APISecret:  p.Secret("livekit_api_secret"),
		Multiuser:  true,
		Users:      make([]auth.UserSpec, 0),
		DataTopic:  "chat",
		RoomPrefix: routeRoomPrefix(p),
	}
	if err := cfg.ValidateForRole("server"); err != nil {
		return app.Settings{}, err
	}
	return livekitSettings(cfg, p, true)
}

func livekitSettings(cfg lk.Config, p app.RouteParams, server bool) (app.Settings, error) {
	raw, err := app.MarshalTransportOptions(cfg, server)
	if err != nil {
		return app.Settings{}, err
	}

	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return app.Settings{}, err
	}
	for key, value := range obj {
		if text, ok := value.(string); ok && strings.TrimSpace(text) == "" {
			delete(obj, key)
		}
	}
	raw, err = json.Marshal(obj)
	if err != nil {
		return app.Settings{}, err
	}
	out := app.Settings{
		Name:      p.RouteName,
		Type:      "livekit_datachannel",
		Transport: raw,
	}
	if !server {
		out.UserID = p.UserID
	}
	out.ExitNodeID = p.ExitNodeID
	out.EncryptionPassword = p.Secret("encryption_password")
	return out, nil
}

func transportHasKey(raw json.RawMessage, key string) bool {
	if len(raw) == 0 {
		return false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return false
	}
	_, ok := obj[key]
	return ok
}

func stringField(obj map[string]any, key string) string {
	value, _ := obj[key].(string)
	return value
}

func finalizeRoute(ctx app.RouteContext, raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("livekit: finalize route transport: %w", err)
	}
	userID := strings.TrimSpace(stringField(obj, "user_id"))
	prefix := strings.TrimSpace(stringField(obj, "room_prefix"))
	if ctx.Role == app.RouteRoleSubscription {
		if userID == "" {
			userID = strings.TrimSpace(ctx.UserID)
		}
		if prefix == "" {
			prefix = routeRoomPrefix(ctx)
		}
	}
	if signal := strings.TrimSpace(stringField(obj, "signal_url")); signal != "" {
		obj["signal_url"] = lk.NormalizeSignalURL(signal)
	}
	if prefix != "" && userID != "" {
		obj["room_prefix"] = prefix
		obj["user_id"] = userID
		obj["room"] = lk.RoomForUser(prefix, userID)
	}
	for key, value := range obj {
		if text, ok := value.(string); ok && strings.TrimSpace(text) == "" {
			delete(obj, key)
		}
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("livekit: encode finalized route transport: %w", err)
	}
	return out, nil
}
