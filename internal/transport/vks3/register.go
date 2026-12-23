package vks3

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/netdial"
	"github.com/Esteviredzu/shampoore/internal/provider/s3"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
	sobj "github.com/Esteviredzu/shampoore/internal/transport/engine/sobj"
)

func init() {
	defaults := app.Values{
		"mux_flush_ms":        20,
		"mux_flush_threshold": 12000,
	}

	err := app.RegisterDescriptor(app.Descriptor{
		Kind:        kind,
		DisplayName: "VK Cloud S3",
		Engine:      sobj.Kind,
		Description: "Tunnel through a bucket in VK Cloud Object Storage",
		Fields: []app.Field{
			{
				Key:         "endpoint",
				Label:       "Домен / Endpoint",
				Type:        app.FieldTypeText,
				Required:    false,
				Default:     DefaultEndpoint,
				Placeholder: DefaultEndpoint,
				Hint:        "VK Cloud Object Storage endpoint, e.g. hb.ru-msk.vkcloud-storage.ru or hb.kz-ast.vkcloud-storage.ru",
			},
			{
				Key:      "access_key",
				Label:    "Access Key",
				Type:     app.FieldTypeText,
				Required: true,
				Hint:     "Account access key for VK Cloud Object Storage",
			},
			{
				Key:      "secret_key",
				Label:    "Secret Key",
				Type:     app.FieldTypePassword,
				Required: true,
				Hint:     "Account secret key for VK Cloud Object Storage",
			},
			{
				Key:         "bucket",
				Label:       "Bucket Name",
				Type:        app.FieldTypeText,
				Required:    false,
				Placeholder: "media-cache-…",
				Hint:        "Leave empty to provision a neutral bucket automatically; the exit creates it on first start",
			},
			{
				Key:      "region",
				Label:    "Region",
				Type:     app.FieldTypeText,
				Required: false,
				Advanced: true,
				Default:  DefaultRegion,
				Hint:     "SigV4 region of the pool (ru-msk, kz-ast, …)",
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
			{Key: "user_id", Label: "User ID", Type: app.FieldTypeText, Required: false, Internal: true, Role: app.RoleIdentity, Hint: "Isolate objects under <tunnel_id>/users/<user_id>/"},
			{Key: "use_ssl", Label: "Use SSL", Type: app.FieldTypeBool, Required: false, Internal: true, Default: "true", Hint: "Derived from the endpoint scheme; never shown in the panel"},
			{Key: "multiuser", Label: "Multiuser server", Type: app.FieldTypeBool, Required: false, Internal: true, Role: app.RoleMultiuser, Hint: "Server only: serve every <tunnel_id>/users/<user_id>/ prefix"},
			{Key: "tunnel_id", Label: "Tunnel ID", Type: app.FieldTypeText, Required: false, Internal: true, Hint: "Server-managed object namespace, provisioned per route"},
		},
		Defaults:      defaults,
		DomainField:   "endpoint",
		DefaultScheme: "https",
		Caps: app.Capabilities{
			Multiuser: app.MultiuserConfig{},
			Secrets: app.SecretProviderFunc(func() []capability.SecretSpec {
				return []capability.SecretSpec{
					{
						Key:       "bucket",
						Label:     "Bucket Name",
						Generator: capability.SecretGenerator{Kind: "hex", Bytes: bucketHashBytes, Prefix: bucketPrefix},
						Aliases:   []string{"s3_bucket"},
						Editable:  true,
					},
					{
						Key:       "tunnel_id",
						Label:     "Tunnel ID",
						Generator: capability.SecretGenerator{Kind: "hex", Bytes: 6},
						Editable:  false,
					},
				}
			}),
		},
		EncodeURL: encodeURL,
		DecodeURL: decodeURL,
		Validate:  validate,

		BuildSubscriptionConfig: buildSubscriptionConfig,
		BuildServerConfig:       buildServerConfig,
	})
	if err != nil {
		panic(err)
	}
}

func wrapEncryptionForUser(inner transport.Pipe, password, role, userID string, logger logging.ContextLogger) (transport.Pipe, error) {
	if strings.TrimSpace(password) == "" {
		return nil, errors.New("vks3: encryption_password is required")
	}
	if role == "server" {
		return security.WrapServerPipe(inner, security.ServerWrapOptions{
			Password: password,
			UserID:   userID,
		}, logger)
	}
	return security.WrapClientPipe(inner, password, userID, logger)
}

func wrapServerPipeForUser(inner transport.Pipe, password, userID string, resolver func(string) (string, error), logger logging.ContextLogger) (transport.Pipe, error) {
	return security.WrapServerPipe(inner, security.ServerWrapOptions{
		Password:         password,
		UserID:           userID,
		ResolvePassword:  resolver,
		RequireHandshake: true,
	}, logger)
}

func resolveBuild(ctx context.Context, s *app.Settings, logger logging.ContextLogger) (Config, string, []string, error) {
	cfg := DefaultConfig()
	if data := s.TransportData(); len(data) > 0 {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return cfg, "", nil, err
		}
	}
	if cfg.UserID == "" {
		cfg.UserID = s.UserID
	}
	if err := cfg.Validate(); err != nil {
		return cfg, "", nil, err
	}

	password := s.EncryptionPassword
	if cfg.EncryptionPassword != "" && strings.TrimSpace(password) == "" {
		password = cfg.EncryptionPassword
	}
	if cfg.EncryptionPassword != "" && password != cfg.EncryptionPassword {
		logger.Debug("vks3: settings encryption password overrides the legacy transport field")
	}
	if strings.TrimSpace(password) == "" {
		return cfg, "", nil, errors.New("vks3: encryption_password is required")
	}

	bypass := []string{cfg.Endpoint}
	for _, ip := range netdial.ResolveIPv4(ctx, cfg.Endpoint) {
		bypass = append(bypass, ip)
	}
	return cfg, password, bypass, nil
}

func buildClient(
	ctx context.Context,
	s *app.Settings,
	cfg Config,
	password string,
	logger logging.ContextLogger,
	bypass []string,
) (*app.BuildResult, error) {
	pipe, err := NewPipe(&cfg, app.RoleClient, logger)
	if err != nil {
		return nil, err
	}
	pipe.SetRetryGate(retry.FromContext(ctx))
	secured, err := wrapEncryptionForUser(pipe, password, app.RoleClient, cfg.UserID, logger)
	if err != nil {
		return nil, fmt.Errorf("vks3: wrap encryption: %w", err)
	}
	logger.Info("vks3: ready (endpoint=", cfg.Endpoint, ", bucket=", cfg.Bucket,
		", region=", cfg.Region, ", role=", app.RoleClient, ", user=", cfg.UserID, ")")

	return &app.BuildResult{
		Transport:   transport.NewAsyncStart(newTransport(secured)),
		BypassHosts: bypass,
	}, nil
}

func buildServer(
	ctx context.Context,
	s *app.Settings,
	cfg Config,
	password string,
	logger logging.ContextLogger,
	eff app.Values,
	bypass []string,
) (*app.BuildResult, error) {
	if cfg.Multiuser {
		registry, err := buildUserRegistry(cfg.Users)
		if err != nil {
			return nil, err
		}
		engineCfg := engineConfig(&cfg)
		store, err := s3.NewStore(&engineCfg, Profile())
		if err != nil {
			return nil, err
		}
		srv := newMultiServer(cfg, logger, registry, password, store, app.Values{
			"mux_flush_ms":        eff.Int("mux_flush_ms", 20),
			"mux_flush_threshold": eff.Int("mux_flush_threshold", 12000),
		})
		srv.SetExitNodeID(s.ExitNodeID)
		logger.Info("vks3: multiuser server ready (endpoint=", cfg.Endpoint,
			", bucket=", cfg.Bucket, ", region=", cfg.Region, ", users=", len(cfg.Users), ")")
		return &app.BuildResult{
			SessionServer: srv,
			UserRegistry:  registry,
			BypassHosts:   bypass,
		}, nil
	}

	pipe, err := NewPipe(&cfg, app.RoleServer, logger)
	if err != nil {
		return nil, err
	}
	pipe.SetRetryGate(retry.FromContext(ctx))
	secured, err := wrapEncryptionForUser(pipe, password, app.RoleServer, cfg.UserID, logger)
	if err != nil {
		return nil, fmt.Errorf("vks3: wrap encryption: %w", err)
	}
	logger.Info("vks3: ready (endpoint=", cfg.Endpoint, ", bucket=", cfg.Bucket,
		", region=", cfg.Region, ", role=", app.RoleServer, ", user=", cfg.UserID, ")")

	return &app.BuildResult{
		Transport:   transport.NewAsyncStart(newTransport(secured)),
		BypassHosts: bypass,
	}, nil
}

func decodeURL(q url.Values) (json.RawMessage, error) {
	cfg := DefaultConfig()
	cfg.Endpoint = q.Get("endpoint")
	cfg.Bucket = q.Get("bucket")
	cfg.AccessKey = q.Get("access_key")
	cfg.SecretKey = q.Get("secret_key")
	cfg.Region = q.Get("region")
	cfg.EncryptionPassword = q.Get("encryption_password")
	cfg.TunnelID = q.Get("tunnel_id")
	cfg.UTLSProfile = strings.TrimSpace(q.Get("utls_profile"))
	cfg.UserID = q.Get("user_id")
	cfg.Multiuser, _ = strconv.ParseBool(q.Get("multiuser"))
	return json.Marshal(cfg)
}

func encodeURL(raw json.RawMessage, q url.Values) error {
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	if cfg.Endpoint != "" {
		q.Set("endpoint", cfg.Endpoint)
	}
	q.Set("bucket", cfg.Bucket)
	q.Set("access_key", cfg.AccessKey)
	q.Set("secret_key", cfg.SecretKey)
	if cfg.Region != "" {
		q.Set("region", cfg.Region)
	}
	if cfg.TunnelID != "" {
		q.Set("tunnel_id", cfg.TunnelID)
	}
	if cfg.UTLSProfile != "" {
		q.Set("utls_profile", cfg.UTLSProfile)
	}
	if cfg.UserID != "" {
		q.Set("user_id", cfg.UserID)
	}
	return nil
}

func validate(raw json.RawMessage) error {
	cfg := DefaultConfig()
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return err
		}
	}
	return cfg.Validate()
}

func routeConfig(p app.RouteParams, server bool) Config {
	cfg := DefaultConfig()
	if len(p.Transport) > 0 {
		_ = json.Unmarshal(p.Transport, &cfg)
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = app.HostOnly(p.Domain)
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultEndpoint
	}
	if key := strings.TrimSpace(p.Secret("access_key")); key != "" && cfg.AccessKey == "" {
		cfg.AccessKey = key
	}
	if key := strings.TrimSpace(p.Secret("secret_key")); key != "" && cfg.SecretKey == "" {
		cfg.SecretKey = key
	}
	if b := strings.TrimSpace(p.Secret("bucket")); b != "" && cfg.Bucket == "" {
		cfg.Bucket = b
	}
	if t := strings.TrimSpace(p.Secret("tunnel_id")); t != "" && cfg.TunnelID == "" {
		cfg.TunnelID = t
	}
	if cfg.TunnelID == "" {
		cfg.TunnelID = routeTunnelID(p)
	}
	if cfg.Region == "" {
		cfg.Region = DefaultRegion
	}

	cfg.EncryptionPassword = p.Secret("encryption_password")
	if server {
		cfg.Multiuser = true
		cfg.Users = make([]auth.UserSpec, 0)
	} else {
		cfg.UserID = p.UserID
	}
	return cfg
}

func routeTunnelID(p app.RouteParams) string {
	if p.RouteID > 0 || strings.TrimSpace(p.RouteName) != "" {
		return p.Namespace()
	}
	return "route"
}

func buildSubscriptionConfig(p app.RouteParams) (app.Settings, error) {
	return settingsFor(routeConfig(p, false), p, false)
}

func buildServerConfig(p app.RouteParams) (app.Settings, error) {
	return settingsFor(routeConfig(p, true), p, true)
}

func settingsFor(cfg Config, p app.RouteParams, server bool) (app.Settings, error) {
	if err := cfg.Validate(); err != nil {
		return app.Settings{}, err
	}

	raw, err := app.MarshalTransportOptions(cfg, server)
	if err != nil {
		return app.Settings{}, err
	}
	out := app.Settings{
		Name:      p.RouteName,
		Type:      kind,
		Transport: raw,
	}
	if !server {
		out.UserID = p.UserID
	}
	out.ExitNodeID = p.ExitNodeID
	out.EncryptionPassword = p.Secret("encryption_password")
	return out, nil
}
