package silo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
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
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

func init() {
	defaults := app.Values{
		"mux_flush_ms":        20,
		"mux_flush_threshold": 12000,
	}

	if err := app.RegisterEngine(app.EngineDescriptor{
		Kind:        "sobj",
		DisplayName: "Secure object storage",
		Description: "S3-compatible object store polled as a byte channel",
	}); err != nil {
		panic(err)
	}

	err := app.RegisterDescriptor(app.Descriptor{
		Kind:        kind,
		DisplayName: "Silo S3",
		Engine:      "sobj",
		Description: "Tunnel over Silo object storage",
		Fields: []app.Field{
			{Key: "endpoint", Label: "Домен / Endpoint", Type: app.FieldTypeText, Required: true, Placeholder: "s3.example.com"},
			{Key: "bucket", Label: "Bucket Name", Type: app.FieldTypeText, Required: true},
			{Key: "access_key", Label: "Access Key", Type: app.FieldTypeText, Required: true},
			{Key: "secret_key", Label: "Secret Key", Type: app.FieldTypePassword, Required: true},
			{Key: "utls_profile", Label: "uTLS Profile", Type: app.FieldTypeText, Required: false, Advanced: true, Options: utlsdial.SupportedProfiles(), Placeholder: "chrome", Hint: "chrome (default), random, firefox, safari, ios, edge"},
			{Key: "user_id", Label: "User ID", Type: app.FieldTypeText, Required: false, Internal: true, Role: app.RoleIdentity, Hint: "Isolate objects under <tunnel_id>/users/<user_id>/"},
			{Key: "use_ssl", Label: "Use SSL", Type: app.FieldTypeBool, Required: false, Internal: true, Default: "true", Hint: "Derived from the endpoint scheme; never shown in the panel"},
			{Key: "multiuser", Label: "Multiuser server", Type: app.FieldTypeBool, Required: false, Internal: true, Role: app.RoleMultiuser, Hint: "Server only: serve every <tunnel_id>/users/<user_id>/ prefix"},
			{Key: "tunnel_id", Label: "Tunnel ID", Type: app.FieldTypeText, Required: false, Internal: true, Role: app.RoleNamespace, Hint: "Server-managed object namespace (route-<id> / route-<parent>-<child>)"},
		},
		Defaults:      defaults,
		DomainField:   "endpoint",
		DefaultScheme: "https",
		Caps: app.Capabilities{
			Relay:     relayProvider{},
			Multiuser: app.MultiuserConfig{},
			Secrets: app.SecretProviderFunc(func() []capability.SecretSpec {
				return []capability.SecretSpec{
					{
						Key:       "minio_root_user",
						Label:     "MinIO Root User",
						Generator: capability.SecretGenerator{Kind: "hex", Bytes: 6, Prefix: "shampoore-"},
						Aliases:   []string{"s3_access_key", "access_key"},
						Editable:  true,
					},
					{
						Key:       "minio_root_password",
						Label:     "MinIO Root Password",
						Generator: capability.SecretGenerator{Kind: "hex", Bytes: 24},
						Aliases:   []string{"s3_secret_key", "secret_key"},
						Editable:  true,
					},
					{
						Key:       "tunnel_id",
						Label:     "Tunnel ID",
						Generator: capability.SecretGenerator{Kind: "literal", Prefix: "shampoore"},
						Editable:  false,
					},
					{
						Key:       "s3_bucket",
						Label:     "S3 Bucket",
						Generator: capability.SecretGenerator{Kind: "hex", Bytes: 4, Prefix: "shampoore-"},
						Aliases:   []string{"bucket"},
						Editable:  true,
					},
				}
			}),
		},
		EncodeURL: encodeURL,
		DecodeURL: decodeURL,
		Validate:  validate,

		Aliases:                 []string{"silo"},
		BuildSubscriptionConfig: buildSubscriptionConfig,
		BuildServerConfig:       buildServerConfig,
		RelayUpstream:           "silo:9000",
		RelaySecrets:            []string{"minio_root_user", "minio_root_password", "s3_bucket"},
	})
	if err != nil {
		panic(err)
	}
}

func wrapEncryptionForUser(inner transport.Pipe, password, role, userID string, logger logging.ContextLogger) (transport.Pipe, error) {
	if strings.TrimSpace(password) == "" {
		return nil, errors.New("silo: encryption_password is required")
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
		logger.Debug("silo: settings encryption password overrides the legacy transport field")
	}
	if strings.TrimSpace(password) == "" {
		return cfg, "", nil, errors.New("silo: encryption_password is required")
	}

	host := cfg.Endpoint
	if h, _, err := net.SplitHostPort(cfg.Endpoint); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	bypass := []string{}
	if host != "" {
		bypass = append(bypass, host)
		bypass = append(bypass, netdial.ResolveIPv4(ctx, host)...)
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
		return nil, fmt.Errorf("silo: wrap encryption: %w", err)
	}
	if password != "" {
		logger.Info("silo: XChaCha20-Poly1305 encryption enabled")
	}
	logger.Info("silo: ready (endpoint=", cfg.Endpoint, ", bucket=", cfg.Bucket,
		", role=", app.RoleClient, ", user=", cfg.UserID, ")")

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
		store, err := newMinioStore(&cfg)
		if err != nil {
			return nil, err
		}
		srv := newMultiServer(cfg, logger, registry, password, store, app.Values{
			"mux_flush_ms":        eff.Int("mux_flush_ms", 20),
			"mux_flush_threshold": eff.Int("mux_flush_threshold", 12000),
		})
		srv.SetExitNodeID(s.ExitNodeID)
		logger.Info("silo: multiuser server ready (endpoint=", cfg.Endpoint,
			", bucket=", cfg.Bucket, ", users=", len(cfg.Users), ")")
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
		return nil, fmt.Errorf("silo: wrap encryption: %w", err)
	}
	if password != "" {
		logger.Info("silo: XChaCha20-Poly1305 encryption enabled")
	}
	logger.Info("silo: ready (endpoint=", cfg.Endpoint, ", bucket=", cfg.Bucket,
		", role=", app.RoleServer, ", user=", cfg.UserID, ")")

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
	q.Set("endpoint", cfg.Endpoint)
	q.Set("bucket", cfg.Bucket)
	q.Set("access_key", cfg.AccessKey)
	q.Set("secret_key", cfg.SecretKey)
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

func routeTunnelID(p app.RouteParams) string {
	if p.RouteID > 0 || strings.TrimSpace(p.RouteName) != "" {
		return p.Namespace()
	}
	return "route"
}

func routeSiloConfig(p app.RouteParams, server bool) Config {
	cfg := DefaultConfig()
	cfg.Endpoint = app.HostOnly(p.Domain)
	cfg.AccessKey = strings.TrimSpace(p.Secret("s3_access_key"))
	cfg.SecretKey = strings.TrimSpace(p.Secret("s3_secret_key"))
	if cfg.AccessKey == "" {
		cfg.AccessKey = p.Secret("minio_root_user")
	}
	if cfg.SecretKey == "" {
		cfg.SecretKey = p.Secret("minio_root_password")
	}
	cfg.Bucket = p.Secret("s3_bucket")
	cfg.UseSSL = !strings.HasPrefix(strings.ToLower(strings.TrimSpace(p.Domain)), "http://")
	cfg.TunnelID = routeTunnelID(p)
	cfg.EncryptionPassword = p.Secret("encryption_password")
	if server {
		cfg.Multiuser = true
		cfg.Users = make([]auth.UserSpec, 0)
	} else {
		cfg.UserID = p.UserID
	}
	return cfg
}

func buildSubscriptionConfig(p app.RouteParams) (app.Settings, error) {
	return siloSettings(routeSiloConfig(p, false), p, false)
}

func buildServerConfig(p app.RouteParams) (app.Settings, error) {
	return siloSettings(routeSiloConfig(p, true), p, true)
}

func siloSettings(cfg Config, p app.RouteParams, server bool) (app.Settings, error) {
	if err := cfg.Validate(); err != nil {
		return app.Settings{}, err
	}
	raw, err := app.MarshalTransportOptions(cfg, server)
	if err != nil {
		return app.Settings{}, err
	}
	out := app.Settings{
		Name:      p.RouteName,
		Type:      "silo",
		Transport: raw,
	}
	if !server {
		out.UserID = p.UserID
	}
	out.ExitNodeID = p.ExitNodeID
	out.EncryptionPassword = p.Secret("encryption_password")
	return out, nil
}
