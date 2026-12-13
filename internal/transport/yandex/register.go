package yandex

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/reliability"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/netdial"
)

const (
	kind = "yandex"
)

func init() {
	if err := app.RegisterEngine(app.EngineDescriptor{
		Kind:        "board",
		DisplayName: "Collaborative board",
		Description: "Shared drawing board polled as an append-only byte channel",
	}); err != nil {
		panic(err)
	}

	defaults := app.Values{
		"mux_flush_ms":        20,
		"mux_flush_threshold": 12000,

		"reliable_window": 64,
		"reliable_chunk":  9000,
	}

	err := app.RegisterDescriptor(app.Descriptor{
		Kind:        kind,
		DisplayName: "Yandex Board",
		Engine:      "board",
		Description: "Yandex Board as a channel",
		Fields: []app.Field{
			{
				Key:      "hash",
				Label:    "Ссылка / хэш доски",
				Type:     app.FieldTypeText,
				Required: true,
				Hint:     "Вставьте ссылку на доску или 32 hex-символа из URL",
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
			{
				Key:      "multiuser",
				Label:    "Multiuser server",
				Type:     app.FieldTypeBool,
				Required: false,
				Internal: true,
				Role:     app.RoleMultiuser,
				Hint:     "Server only: authorize every user through the registry (set by the panel)",
			},
		},
		Defaults: defaults,
		Caps: app.Capabilities{
			Client:    app.ClientConfigFunc(buildSubscriptionConfig),
			Server:    app.ServerConfigAdapter{ExitFn: buildServerConfig, SubflowFn: buildServerConfig},
			Multiuser: app.MultiuserConfig{},
		},
		DecodeURL: decodeURL,
		EncodeURL: encodeURL,
		Validate:  validate,

		FinalizeRoute:           finalizeRoute,
		NormalizeRouteTransport: normalizeRouteTransport,
		ClientTransport:         clientTransport,
		ChannelKey: func(raw json.RawMessage) string {
			var cfg Config
			if len(raw) > 0 {
				if err := json.Unmarshal(raw, &cfg); err != nil {
					return ""
				}
			}
			return NormalizeBoardHash(cfg.Hash)
		},
	})
	if err != nil {
		panic(err)
	}
}

type yandexBuildEnv struct {
	cfg      Config
	password string
	resolver func(string) (string, error)
	bypass   []string
}

func resolveBuild(s *app.Settings, role string, registry *auth.UserRegistry, logger logging.ContextLogger) (yandexBuildEnv, error) {
	cfg := DefaultConfig()
	if data := s.TransportData(); len(data) > 0 {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return yandexBuildEnv{}, err
		}
	}
	if err := cfg.Validate(); err != nil {
		return yandexBuildEnv{}, err
	}

	logger.Info("yandex: namespace=", cfg.Namespace)

	namespace := effectiveNamespace(cfg)
	password := pipePassword(namespace, s.EncryptionPassword)
	if namespace == "" {
		logger.Warn("yandex: transport namespace is empty; SecurePipe is not route-salted (regenerate the route config)")
	}
	return yandexBuildEnv{
		cfg:      cfg,
		password: password,
		resolver: namespacePasswordResolver(namespace, passwordResolverForRole(role, registry, s.EncryptionPassword)),
		bypass:   boardBypass(context.Background()),
	}, nil
}

func boardBypass(ctx context.Context) []string {
	hosts := boardBypassHosts()
	bypass := append([]string{}, hosts...)
	for _, host := range hosts {
		bypass = append(bypass, netdial.ResolveIPv4(ctx, host)...)
	}
	return bypass
}

func newSession(
	ctx context.Context,
	s *app.Settings,
	role string,
	env yandexBuildEnv,
	logger logging.ContextLogger,
	eff app.Values,
) (*reliability.ReliableSession, error) {
	cfg := env.cfg

	connector := func(connectCtx context.Context) (*BoardClient, error) {
		creds, err := Bootstrap(connectCtx, cfg.Hash, cfg.UTLSProfile)
		if err != nil {
			return nil, err
		}
		logger.Info("yandex: bootstrap ok; hash=", creds.Presentation)
		logger.Info("yandex: participant=", creds.Participant)
		boardCfg := DefaultBoardConfig()
		boardCfg.QueueSize = cfg.BoardQueue
		boardCfg.HeartbeatDisabled = cfg.HeartbeatDisabled
		boardCfg.UTLSProfile = cfg.UTLSProfile
		boardCfg.Session = creds.session
		client := NewBoardClient(logger, creds, boardCfg)
		if err := client.Connect(connectCtx); err != nil {
			return nil, err
		}
		return client, nil
	}

	pipeCfg := DefaultPipeConfig()
	pipeCfg.QueueSize = cfg.PipeQueue
	pipeCfg.SendBatch = cfg.SendBatch
	pipeCfg.SendFlushMs = cfg.SendFlushMs
	pipeCfg.DeleteEnabled = cfg.EffectiveDeleteEnabled()
	pipeCfg.DeleteBatch = cfg.DeleteBatch
	pipeCfg.DeleteFlushMs = cfg.DeleteFlushMs
	pipeCfg.StatsEnabled = !cfg.StatsDisabled

	pipe := NewYandexPipeLazy(connector, logger, pipeCfg)

	return reliability.NewReliableSession(pipe, logger, reliability.Config{
		Window:             eff.Int("reliable_window", 64),
		ChunkSize:          eff.Int("reliable_chunk", 9000),
		EncryptionPassword: env.password,
		Role:               role,
		UserID:             s.UserID,
		PasswordResolver:   env.resolver,
	})
}

func buildClient(
	ctx context.Context,
	s *app.Settings,
	logger logging.ContextLogger,
	eff app.Values,
) (*app.BuildResult, error) {
	env, err := resolveBuild(s, app.RoleClient, nil, logger)
	if err != nil {
		return nil, err
	}
	session, err := newSession(ctx, s, app.RoleClient, env, logger, eff)
	if err != nil {
		return nil, err
	}
	return &app.BuildResult{
		Transport:   session,
		BypassHosts: env.bypass,
	}, nil
}

func buildServer(
	ctx context.Context,
	s *app.Settings,
	logger logging.ContextLogger,
	eff app.Values,
) (*app.BuildResult, error) {
	cfg := DefaultConfig()
	if data := s.TransportData(); len(data) > 0 {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return nil, err
		}
	}
	registry, err := buildUserRegistry(cfg.Users)
	if err != nil {
		return nil, err
	}
	env, err := resolveBuild(s, app.RoleServer, registry, logger)
	if err != nil {
		return nil, err
	}
	session, err := newSession(ctx, s, app.RoleServer, env, logger, eff)
	if err != nil {
		return nil, err
	}

	var sides []app.SideService
	if cfg.EffectiveWorkerEnabled() {
		workerCfg := WorkerConfig{
			Threshold:    time.Duration(cfg.WorkerThresholdSec) * time.Second,
			ScanInterval: time.Duration(cfg.WorkerScanSec) * time.Second,
			BatchSize:    cfg.WorkerBatch,
			BatchPause:   time.Duration(cfg.WorkerBatchPauseMs) * time.Millisecond,
			UTLSProfile:  cfg.UTLSProfile,
		}
		sides = append(sides, NewCleanupWorker(cfg.Hash, cfg.UTLSProfile, logger, workerCfg))
	}

	srv := app.NewSingleSessionServer(session, logger, tunnel.Config{
		FlushThreshold: eff.Int("mux_flush_threshold", 12000),
		FlushInterval:  time.Duration(eff.Int("mux_flush_ms", 20)) * time.Millisecond,
		FlushJitter:    time.Duration(eff.Int("mux_flush_jitter_ms", 10)) * time.Millisecond,
		Registry:       registry,
		ExitNodeID:     s.ExitNodeID,
	}, registry, userIDs(cfg.Users))
	return &app.BuildResult{
		SessionServer: srv,
		UserRegistry:  registry,
		BypassHosts:   env.bypass,
		Side:          sides,
	}, nil
}

func buildUserRegistry(specs []auth.UserSpec) (*auth.UserRegistry, error) {
	registry := auth.NewRegistry()
	if err := registry.Replace(specs); err != nil {
		return nil, fmt.Errorf("yandex: users: %w", err)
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

func namespacePassword(namespace, password string) string {
	namespace = normalizeNamespace(namespace)
	if namespace == "" || password == "" {
		return password
	}
	return password + "\x00" + namespace
}

func normalizeNamespace(namespace string) string {
	return strings.TrimSpace(namespace)
}

func effectiveNamespace(cfg Config) string {
	return normalizeNamespace(cfg.Namespace)
}

func pipePassword(namespace, password string) string {
	return namespacePassword(namespace, password)
}

func PipePassword(raw json.RawMessage, password string) string {
	cfg := DefaultConfig()
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return namespacePassword("", password)
		}
	}
	return pipePassword(effectiveNamespace(cfg), password)
}

func namespacePasswordResolver(namespace string, resolver func(string) (string, error)) func(string) (string, error) {
	if resolver == nil {
		return nil
	}
	return func(userID string) (string, error) {
		password, err := resolver(userID)
		if err != nil {
			return "", err
		}
		return namespacePassword(namespace, password), nil
	}
}

func boardBypassHosts() []string {
	hosts := []string{"boards.yandex.ru", "yandex.ru"}
	for _, raw := range []string{boardsWSPath, boardsOrigin, boardOrigin} {
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Hostname() == "" {
			continue
		}
		hosts = append(hosts, parsed.Hostname())
	}
	seen := make(map[string]struct{}, len(hosts))
	out := make([]string, 0, len(hosts))
	for _, host := range hosts {
		host = strings.ToLower(strings.TrimSpace(host))
		if host == "" {
			continue
		}
		if _, ok := seen[host]; ok {
			continue
		}
		seen[host] = struct{}{}
		out = append(out, host)
	}
	return out
}

func stringField(obj map[string]any, key string) string {
	value, _ := obj[key].(string)
	return value
}

func normalizeRouteTransport(raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("yandex: normalize route transport: %w", err)
	}
	if hash := NormalizeBoardHash(stringField(obj, "hash")); hash != "" {
		obj["hash"] = hash
	}
	delete(obj, "board_url")
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("yandex: encode route transport: %w", err)
	}
	return out, nil
}

func clientTransport(raw json.RawMessage) (json.RawMessage, error) {
	cfg := DefaultConfig()
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("yandex: client transport: %w", err)
		}
	}
	out := map[string]any{}
	if hash := NormalizeBoardHash(cfg.Hash); hash != "" {
		out["hash"] = hash
	}
	if namespace := effectiveNamespace(cfg); namespace != "" {
		out["namespace"] = namespace
	}
	if profile := strings.TrimSpace(cfg.UTLSProfile); profile != "" {
		out["utls_profile"] = profile
	}
	return json.Marshal(out)
}

func finalizeRoute(ctx app.RouteContext, raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("yandex: finalize route transport: %w", err)
	}
	if hash := NormalizeBoardHash(stringField(obj, "hash")); hash != "" {
		obj["hash"] = hash
	}
	obj["namespace"] = normalizeNamespace(ctx.Namespace())
	for key, value := range obj {
		if text, ok := value.(string); ok && strings.TrimSpace(text) == "" {
			delete(obj, key)
		}
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("yandex: encode finalized route transport: %w", err)
	}
	return out, nil
}

func routeServerConfig(p app.RouteParams) (app.Settings, error) {
	cfg := DefaultConfig()
	if len(p.Transport) > 0 {
		if err := json.Unmarshal(p.Transport, &cfg); err != nil {
			return app.Settings{}, fmt.Errorf("yandex: decode route transport: %w", err)
		}
	}
	if err := cfg.Validate(); err != nil {
		return app.Settings{}, err
	}
	cfg.Multiuser = true
	cfg.Users = []auth.UserSpec{}
	return yandexSettings(cfg, p, true)
}

func buildSubscriptionConfig(p app.RouteParams) (app.Settings, error) {
	cfg := DefaultConfig()
	if len(p.Transport) > 0 {
		if err := json.Unmarshal(p.Transport, &cfg); err != nil {
			return app.Settings{}, fmt.Errorf("yandex: decode route transport: %w", err)
		}
	}
	if err := cfg.Validate(); err != nil {
		return app.Settings{}, err
	}
	return yandexSettings(cfg, p, false)
}

func buildServerConfig(p app.RouteParams) (app.Settings, error) {
	return routeServerConfig(p)
}

func yandexSettings(cfg Config, p app.RouteParams, server bool) (app.Settings, error) {

	cfg.Namespace = normalizeNamespace(p.Namespace())
	raw, err := app.MarshalTransportOptions(cfg, server)
	if err != nil {
		return app.Settings{}, err
	}
	out := app.Settings{
		Name:               p.RouteName,
		Type:               "yandex",
		Transport:          raw,
		ExitNodeID:         p.ExitNodeID,
		EncryptionPassword: p.EncryptionPassword,
	}
	if !server {
		out.UserID = p.UserID
	}
	return out, nil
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
