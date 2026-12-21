package mimic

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
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/netdial"
	"github.com/Esteviredzu/shampoore/internal/retry"
)

func Register(spec Spec) error {
	if err := spec.validate(); err != nil {
		return err
	}
	return app.RegisterDescriptor(app.Descriptor{
		Kind:          spec.Kind,
		DisplayName:   spec.DisplayName,
		Description:   spec.Description,
		Engine:        spec.Engine,
		Fields:        spec.fields(),
		Defaults:      spec.defaults(),
		DomainField:   spec.DomainField,
		DefaultScheme: spec.DefaultScheme,
		Caps: app.Capabilities{
			Relay:     NewRelayProvider(spec),
			Multiuser: app.MultiuserConfig{},
			Secrets: app.SecretProviderFunc(func() []capability.SecretSpec {
				return []capability.SecretSpec{spec.secretSpec()}
			}),
		},
		DecodeURL: func(q url.Values) (json.RawMessage, error) {
			cfg, err := DecodeQuery(q)
			if err != nil {
				return nil, err
			}
			if cfg.URL == "" || cfg.Secret == "" {
				return nil, fmt.Errorf("%s: url and secret are required", spec.Kind)
			}
			return json.Marshal(cfg)
		},
		EncodeURL: func(raw json.RawMessage, q url.Values) error {
			if len(raw) == 0 {
				return fmt.Errorf("%s: empty transport config", spec.Kind)
			}
			var cfg Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				return err
			}
			EncodeQuery(cfg, q)
			return nil
		},
		Validate: func(raw json.RawMessage) error {
			cfg := Config{}
			if len(raw) > 0 {
				if err := json.Unmarshal(raw, &cfg); err != nil {
					return err
				}
			}
			if err := cfg.Validate(); err != nil {
				return fmt.Errorf("%s: %w", spec.Kind, err)
			}
			return nil
		},
		Aliases:                 spec.aliases(),
		BuildSubscriptionConfig: spec.BuildSubscriptionConfig,
		BuildServerConfig:       spec.BuildServerConfig,
	})
}

func (s Spec) aliases() []string {
	out := []string{s.Kind}
	for _, alias := range s.Aliases {
		if alias = strings.TrimSpace(alias); alias != "" && alias != s.Kind {
			out = append(out, alias)
		}
	}
	return out
}

func (s Spec) validate() error {
	if strings.TrimSpace(s.Kind) == "" {
		return errors.New("mimic: spec kind is empty")
	}
	if strings.TrimSpace(s.Engine) == "" {
		return fmt.Errorf("mimic: %s: engine is required", s.Kind)
	}
	if strings.TrimSpace(s.SecretKey) == "" {
		return fmt.Errorf("mimic: %s: secret key is required", s.Kind)
	}
	if len(s.Profile.DownlinkSpecs) == 0 || len(s.Profile.UplinkSpecs) == 0 {
		return fmt.Errorf("mimic: %s: profile has no downlink/uplink specs", s.Kind)
	}
	if err := s.Profile.Normalize().Validate(); err != nil {
		return fmt.Errorf("mimic: %s: profile: %w", s.Kind, err)
	}
	return nil
}

func (s Spec) defaults() app.Values {
	out := app.NewValues()
	out["mux_flush_ms"] = int(DefaultFlushInterval / time.Millisecond)
	out["mux_flush_threshold"] = DefaultFlushThreshold
	for key, value := range s.Defaults {
		out[key] = value
	}
	return out
}

func (s Spec) secretField() string {
	if field := strings.TrimSpace(s.SecretField); field != "" {
		return field
	}
	return s.SecretKey
}

func (s Spec) secretSpec() capability.SecretSpec {
	aliases := make([]string, 0, 2)
	if field := s.secretField(); field != s.SecretKey {
		aliases = append(aliases, field)
	}
	if alias := strings.TrimSpace(s.SecretAlias); alias != "" && alias != s.SecretKey {
		aliases = append(aliases, alias)
	}
	label := s.SecretLabel
	if strings.TrimSpace(label) == "" {
		label = s.DisplayName + " Session Secret"
	}
	return capability.SecretSpec{
		Key:       s.SecretKey,
		Label:     label,
		Generator: capability.SecretGenerator{Kind: "hex", Bytes: 32},
		Aliases:   aliases,
		Editable:  true,
	}
}

func (s Spec) fields() []app.Field {
	out := make([]app.Field, 0, len(s.ExtraFields)+5)
	out = append(out, app.Field{
		Key:         s.DomainField,
		Label:       "Домен / URL",
		Type:        app.FieldTypeText,
		Required:    true,
		Placeholder: "https://media.example.com",
	})
	out = append(out, app.Field{
		Key:      s.secretField(),
		Label:    s.secretSpec().Label,
		Type:     app.FieldTypePassword,
		Required: true,
		Hint:     "Shared HMAC secret used to sign session tokens (relay broker, clients and exits)",
	})
	out = append(out, s.ExtraFields...)
	out = append(out,
		app.Field{
			Key:         "upstream_url",
			Label:       "Real service URL",
			Type:        app.FieldTypeText,
			Required:    false,
			Advanced:    true,
			ServerOnly:  true,
			Placeholder: s.DefaultUpstreamURL,
			Hint:        "Direct mode only: proxy requests without a valid token here (empty = built-in stub)",
		},
		app.Field{
			Key:         "listen",
			Label:       "Listen Address",
			Type:        app.FieldTypeText,
			Required:    false,
			Advanced:    true,
			ServerOnly:  true,
			Placeholder: DefaultListen,
			Hint:        "Direct mode only: plain HTTP listener behind Caddy; pair mode uses the relay broker",
		},
		app.Field{
			Key:         "utls_profile",
			Label:       "uTLS Profile",
			Type:        app.FieldTypeText,
			Required:    false,
			Advanced:    true,
			Options:     utlsdial.SupportedProfiles(),
			Placeholder: "chrome",
			Hint:        "chrome (default), random, firefox, safari, ios, edge",
		},
		app.Field{
			Key:      "user_id",
			Label:    "User ID",
			Type:     app.FieldTypeText,
			Required: false,
			Internal: true,
			Role:     app.RoleIdentity,
			Hint:     "Multiuser mode: personal tunnel identity",
		},
		app.Field{
			Key:      "multiuser",
			Label:    "Multiuser server",
			Type:     app.FieldTypeBool,
			Required: false,
			Internal: true,
			Role:     app.RoleMultiuser,
			Hint:     "Server only: authorize every request through the user registry",
		},
	)
	return out
}

func (s Spec) buildConfig(settings *app.Settings, role string) (Config, error) {
	cfg := Config{}
	if data := settings.TransportData(); len(data) > 0 {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return cfg, err
		}
	}
	explicitMode := strings.TrimSpace(cfg.Mode) != ""
	cfg = cfg.WithDefaults()
	if role == "server" && !explicitMode && cfg.Listen != "" {
		cfg.Mode = DirectMode
	}
	if cfg.UserID == "" && (role != "server" || !cfg.Multiuser) {
		cfg.UserID = strings.TrimSpace(settings.UserID)
	}
	if cfg.UserID != "" {
		normalized, err := auth.NormalizeUserID(cfg.UserID)
		if err != nil {
			return cfg, fmt.Errorf("%s: %w", s.Kind, err)
		}
		cfg.UserID = normalized
	}
	if err := cfg.ValidateForRole(role); err != nil {
		return cfg, fmt.Errorf("%s: %w", s.Kind, err)
	}
	return cfg, nil
}

func (s Spec) buildClient(
	ctx context.Context,
	settings *app.Settings,
	logger logging.ContextLogger,
) (*app.BuildResult, error) {
	cfg, err := s.buildConfig(settings, app.RoleClient)
	if err != nil {
		return nil, err
	}
	bypass := BypassHosts(ctx, cfg.URL)
	profile := s.ProfileFor(cfg.UTLSProfile)

	if cfg.Role == "" {
		cfg.Role = "client"
	}

	session := stealth.NewSession(stealth.SessionConfig{
		Profile: utlsdial.NormalizeProfile(utlsdial.Profile(profile.UTLSProfile)),
	})
	client, err := NewClientWithSession(s.Kind, s.Engine, profile, cfg, settings.ExitNodeID, nil, logger, session)
	if err != nil {
		return nil, err
	}

	client.SetRetryGate(retry.FromContext(ctx))
	secured, err := security.WrapClientTransport(client, settings.EncryptionPassword, cfg.UserID, logger)
	if err != nil {
		return nil, fmt.Errorf("%s: wrap encryption: %w", s.Kind, err)
	}
	tr := NotifyTransport{Transport: secured, notify: client.NotifyNetworkChanged}
	if strings.TrimSpace(settings.EncryptionPassword) != "" {
		logger.Info(s.Kind + ": XChaCha20-Poly1305 encryption enabled")
	}
	logger.Info(s.Kind+": client ready (url=", cfg.URL, " user=", cfg.UserID,
		" utls=", cfg.UTLSProfile, ")")
	return &app.BuildResult{Transport: tr, BypassHosts: bypass}, nil
}

func (s Spec) buildServer(
	ctx context.Context,
	settings *app.Settings,
	logger logging.ContextLogger,
	eff app.Values,
) (*app.BuildResult, error) {
	cfg, err := s.buildConfig(settings, app.RoleServer)
	if err != nil {
		return nil, err
	}
	bypass := BypassHosts(ctx, cfg.URL)
	profile := s.ProfileFor(cfg.UTLSProfile)

	registry, err := BuildUserRegistry(s.Kind, cfg.Users)
	if err != nil {
		return nil, err
	}
	if cfg.Mode == DirectMode {
		srv, err := NewServer(s, profile, cfg, logger, registry, settings.EncryptionPassword)
		if err != nil {
			return nil, err
		}
		srv.SetExitNodeID(settings.ExitNodeID)
		logger.Info(s.Kind+": direct server ready (listen=", cfg.Listen,
			" upstream=", cfg.UpstreamURL, " users=", len(cfg.Users), ")")
		return &app.BuildResult{
			SessionServer: srv,
			UserRegistry:  registry,
			BypassHosts:   bypass,
		}, nil
	}
	if cfg.Role == "" {
		cfg.Role = "exit"
	}
	muxCfg := tunnel.Config{
		FlushThreshold: eff.Int("mux_flush_threshold", DefaultFlushThreshold),
		FlushInterval:  time.Duration(eff.Int("mux_flush_ms", int(DefaultFlushInterval/time.Millisecond))) * time.Millisecond,
		FlushJitter:    time.Duration(eff.Int("mux_flush_jitter_ms", 10)) * time.Millisecond,
		Registry:       registry,
	}
	srv := NewMultiServer(s, profile, cfg, logger, registry, settings.EncryptionPassword, muxCfg)
	srv.SetExitNodeID(settings.ExitNodeID)
	logger.Info(s.Kind+": exit server ready (url=", cfg.URL,
		" users=", len(cfg.Users), " role=", cfg.Role, ")")
	return &app.BuildResult{
		SessionServer: srv,
		UserRegistry:  registry,
		BypassHosts:   bypass,
	}, nil
}

func (s Spec) BuildSubscriptionConfig(p app.RouteParams) (app.Settings, error) {
	return s.settingsFor(s.routeConfig(p, false), p, false)
}

func (s Spec) BuildServerConfig(p app.RouteParams) (app.Settings, error) {
	return s.settingsFor(s.routeConfig(p, true), p, true)
}

func (s Spec) routeConfig(p app.RouteParams, server bool) Config {
	cfg := Config{
		URL:       app.NormalizeHTTPSURL(p.Domain),
		Secret:    strings.TrimSpace(p.Secret(s.SecretKey)),
		Namespace: p.Namespace(),
	}
	if strings.HasPrefix(strings.ToLower(cfg.URL), "http://") {
		cfg.AllowInsecureHTTP = true
	}
	cfg.Mode = PairMode
	if server {
		cfg.Role = "exit"
		cfg.Multiuser = true
		cfg.Users = make([]auth.UserSpec, 0)
	} else {
		cfg.Role = "client"
		cfg.UserID = p.UserID
	}
	return cfg
}

func (s Spec) settingsFor(cfg Config, p app.RouteParams, server bool) (app.Settings, error) {
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		return app.Settings{}, fmt.Errorf("%s: %w", s.Kind, err)
	}
	if !server && cfg.UserID == "" {
		return app.Settings{}, fmt.Errorf("%s: user_id is required for subscriptions", s.Kind)
	}
	raw, err := app.MarshalTransportOptions(cfg, server)
	if err != nil {
		return app.Settings{}, err
	}
	out := app.Settings{
		Name:      p.RouteName,
		Type:      s.Kind,
		Transport: raw,
	}
	if !server {
		out.UserID = p.UserID
	}
	out.ExitNodeID = p.ExitNodeID
	out.EncryptionPassword = p.Secret("encryption_password")
	return out, nil
}

func BypassHosts(ctx context.Context, rawURL string) []string {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		return nil
	}
	host := u.Hostname()
	out := []string{host}
	out = append(out, netdial.ResolveIPv4(ctx, host)...)
	return out
}
