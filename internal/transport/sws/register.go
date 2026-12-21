package sws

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
	"github.com/Esteviredzu/shampoore/internal/retry"
	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
)

const (
	defaultRoom = "tunnel-1"

	kind = "sws"
)

var shapeDefaults = swsengine.Default()

var defaults = func() app.Values {
	d := swsengine.Default()
	return app.Values{
		"mux_flush_ms":              10,
		"mux_flush_threshold":       12000,
		"shape_batch_window_ms":     d.Batch.WindowMs,
		"shape_batch_jitter_ms":     d.Batch.JitterMs,
		"shape_batch_max_bytes":     d.Batch.MaxBytes,
		"shape_pad_min_total_bytes": d.Padding.MinTotalBytes,
		"shape_pad_max_extra_bytes": d.Padding.MaxExtraBytes,
		"shape_ping_interval_ms":    d.Pulse.PingIntervalMs,
		"shape_read_idle_ms":        d.Pulse.ReadIdleMs,
		"shape_max_rate_kbps":       d.Rate.MaxRateKBps,
	}
}()

func init() {
	err := app.RegisterDescriptor(app.Descriptor{
		Kind:        "sws",
		DisplayName: "Shampoore WebSocket (sws)",
		Engine:      "sws",
		Description: "Binary WebSocket tunnel through a relay server",
		Fields: []app.Field{
			{
				Key:         "server_url",
				Label:       "Домен / Server URL",
				Type:        app.FieldTypeText,
				Required:    true,
				Placeholder: "draw.example.com",
				Hint:        "Public route domain; the wss:// scheme is added automatically",
			},
			{
				Key:         "decoy_repo_url",
				Label:       "Сайт-заглушка / Decoy repo URL",
				Type:        app.FieldTypeText,
				Required:    false,
				ServerOnly:  true,
				Role:        app.RoleDecoyRepo,
				Placeholder: "https://github.com/owner/site",
				Hint:        "GitHub repository or .zip archive served as the decoy site on the relay",
			},
			{
				Key:         "room",
				Label:       "Room ID",
				Type:        app.FieldTypeText,
				Required:    false,
				Advanced:    true,
				Default:     "tunnel-1",
				Placeholder: "tunnel-1",
				Hint:        "Room shared by the client and the exit; keep the default unless you need a custom one",
			},
			{
				Key:      "password",
				Label:    "Room Password",
				Type:     app.FieldTypePassword,
				Required: true,
				Hint:     "Generated automatically; press the dice to rotate it",
			},
			{
				Key:      "batch",
				Label:    "Batching",
				Type:     app.FieldTypeBool,
				Required: false,
				Advanced: true,
				Hint:     "Combine small messages into larger frames",
			},
			{
				Key:      "padding",
				Label:    "Padding",
				Type:     app.FieldTypeBool,
				Required: false,
				Advanced: true,
				Hint:     "Add random padding to hide message sizes",
			},
			{
				Key:      "allow_insecure_ws",
				Label:    "Allow insecure ws://",
				Type:     app.FieldTypeBool,
				Required: false,
				Advanced: true,
				Hint:     "Allow plaintext ws:// URLs (encryption stays optional)",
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
				Key:      "user_id",
				Label:    "User ID",
				Type:     app.FieldTypeText,
				Required: false,
				Internal: true,
				Role:     app.RoleIdentity,
				Hint:     "Multiuser mode: joins the room <room>-<user_id>",
			},
			{
				Key:      "multiuser",
				Label:    "Multiuser server",
				Type:     app.FieldTypeBool,
				Required: false,
				Internal: true,
				Role:     app.RoleMultiuser,
				Hint:     "Server only: run one isolated room session per active user",
			},
			{
				Key:      "shape_batch_window_ms",
				Label:    "Batch window (ms)",
				Type:     app.FieldTypeNumber,
				Required: false,
				Advanced: true,
				Hint:     fmt.Sprintf("Flush window for batched frames (default %d ms, mirrors ws-shape.json batch.window_ms)", shapeDefaults.Batch.WindowMs),
			},
			{
				Key:      "shape_batch_jitter_ms",
				Label:    "Batch jitter (ms)",
				Type:     app.FieldTypeNumber,
				Required: false,
				Advanced: true,
				Hint:     fmt.Sprintf("Random extra delay added to the batch window (default %d ms)", shapeDefaults.Batch.JitterMs),
			},
			{
				Key:      "shape_batch_max_bytes",
				Label:    "Batch max bytes",
				Type:     app.FieldTypeNumber,
				Required: false,
				Advanced: true,
				Hint:     fmt.Sprintf("Flush the batch once this many payload bytes are queued (default %d)", shapeDefaults.Batch.MaxBytes),
			},
			{
				Key:      "shape_pad_min_total_bytes",
				Label:    "Padding target (bytes)",
				Type:     app.FieldTypeNumber,
				Required: false,
				Advanced: true,
				Hint:     fmt.Sprintf("Small frames are padded up to this size plus jitter (default %d)", shapeDefaults.Padding.MinTotalBytes),
			},
			{
				Key:      "shape_pad_max_extra_bytes",
				Label:    "Padding jitter (bytes)",
				Type:     app.FieldTypeNumber,
				Required: false,
				Advanced: true,
				Hint:     fmt.Sprintf("Random padding range above the target (default %d)", shapeDefaults.Padding.MaxExtraBytes),
			},
			{
				Key:      "shape_ping_interval_ms",
				Label:    "Ping interval (ms)",
				Type:     app.FieldTypeNumber,
				Required: false,
				Advanced: true,
				Hint:     fmt.Sprintf("WebSocket heartbeat interval (default %d ms, use the same value in ws-shape.json)", shapeDefaults.Pulse.PingIntervalMs),
			},
			{
				Key:      "shape_read_idle_ms",
				Label:    "Read idle (ms)",
				Type:     app.FieldTypeNumber,
				Required: false,
				Advanced: true,
				Hint:     fmt.Sprintf("Close the socket when nothing (including pongs) arrives for this long (default %d ms)", shapeDefaults.Pulse.ReadIdleMs),
			},
			{
				Key:      "shape_max_rate_kbps",
				Label:    "Max rate (KB/s)",
				Type:     app.FieldTypeNumber,
				Required: false,
				Advanced: true,
				Hint:     fmt.Sprintf("Uplink bandwidth ceiling; 0 disables it (new routes carry the ws-shape.json value: %d)", shapeDefaults.Rate.MaxRateKBps),
			},
		},
		Defaults:      defaults,
		DefaultRelay:  true,
		DomainField:   "server_url",
		DefaultScheme: "wss",
		Caps: app.Capabilities{
			Relay:     relayProvider{},
			Multiuser: app.MultiuserConfig{},
			Secrets: app.SecretProviderFunc(func() []capability.SecretSpec {
				return []capability.SecretSpec{{
					Key:       "sws_password",
					Label:     "Raw WS Password",
					Generator: capability.SecretGenerator{Kind: "hex", Bytes: 32},
					Aliases:   []string{"password"},
					Editable:  true,
				}}
			}),
		},
		DecodeURL: decodeURL,
		EncodeURL: encodeURL,
		Validate:  validate,

		FinalizeRoute: finalizeRoute,

		BuildSubscriptionConfig: buildSubscriptionConfig,
		BuildServerConfig:       buildServerConfig,
		RelayUpstream:           "relay:8787",
		RelaySecrets:            []string{"sws_password"},
	})
	if err != nil {
		panic(err)
	}
}

type Config = swsengine.Config

type ShapeConfig = swsengine.Shape

func decodeURL(q url.Values) (json.RawMessage, error) {
	serverURL := q.Get("server_url")
	room := q.Get("room")
	password := q.Get("password")
	if serverURL == "" || room == "" || password == "" {
		return nil, errors.New("sws: server_url, room and password are required")
	}
	batch, _ := strconv.ParseBool(q.Get("batch"))
	padding, _ := strconv.ParseBool(q.Get("padding"))
	allowInsecure, _ := strconv.ParseBool(q.Get("allow_insecure_ws"))
	multiuser, _ := strconv.ParseBool(q.Get("multiuser"))
	return json.Marshal(Config{
		ServerURL:       serverURL,
		Room:            room,
		Password:        password,
		Batch:           batch,
		Padding:         padding,
		AllowInsecureWS: allowInsecure,
		UTLSProfile:     strings.TrimSpace(q.Get("utls_profile")),
		UserID:          q.Get("user_id"),
		Multiuser:       multiuser,
		Shape:           decodeShapeQuery(q),
	})
}

func decodeShapeQuery(q url.Values) swsengine.Shape {
	var shape swsengine.Shape
	readInt := func(key string, dst *int) {
		raw := strings.TrimSpace(q.Get(key))
		if raw == "" {
			return
		}
		if v, err := strconv.Atoi(raw); err == nil {
			*dst = v
		}
	}
	readInt("shape_batch_window_ms", &shape.Batch.WindowMs)
	readInt("shape_batch_jitter_ms", &shape.Batch.JitterMs)
	readInt("shape_batch_max_bytes", &shape.Batch.MaxBytes)
	readInt("shape_pad_min_total_bytes", &shape.Padding.MinTotalBytes)
	readInt("shape_pad_max_extra_bytes", &shape.Padding.MaxExtraBytes)
	readInt("shape_ping_interval_ms", &shape.Pulse.PingIntervalMs)
	readInt("shape_read_idle_ms", &shape.Pulse.ReadIdleMs)
	readInt("shape_max_rate_kbps", &shape.Rate.MaxRateKBps)
	if shape.Padding.MinTotalBytes > 0 || shape.Padding.MaxExtraBytes > 0 {
		shape.Padding.SetEnabled(true)
	}
	return shape
}

func encodeURL(raw json.RawMessage, q url.Values) error {
	cfg := Config{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return err
		}
	}
	if cfg.ServerURL != "" {
		q.Set("server_url", cfg.ServerURL)
	}
	if cfg.Room != "" {
		q.Set("room", cfg.Room)
	}
	if cfg.Password != "" {
		q.Set("password", cfg.Password)
	}
	if cfg.Batch {
		q.Set("batch", "1")
	}
	if cfg.Padding {
		q.Set("padding", "1")
	}
	if cfg.AllowInsecureWS {
		q.Set("allow_insecure_ws", "1")
	}
	if cfg.UTLSProfile != "" {
		q.Set("utls_profile", cfg.UTLSProfile)
	}
	if cfg.UserID != "" {
		q.Set("user_id", cfg.UserID)
	}
	if cfg.Multiuser {
		q.Set("multiuser", "1")
	}
	encodeShapeQuery(cfg.Shape, q)
	return nil
}

func encodeShapeQuery(shape swsengine.Shape, q url.Values) {
	setInt := func(key string, v int) {
		if v > 0 {
			q.Set(key, strconv.Itoa(v))
		}
	}
	setInt("shape_batch_window_ms", shape.Batch.WindowMs)
	setInt("shape_batch_jitter_ms", shape.Batch.JitterMs)
	setInt("shape_batch_max_bytes", shape.Batch.MaxBytes)
	setInt("shape_pad_min_total_bytes", shape.Padding.MinTotalBytes)
	setInt("shape_pad_max_extra_bytes", shape.Padding.MaxExtraBytes)
	setInt("shape_ping_interval_ms", shape.Pulse.PingIntervalMs)
	setInt("shape_read_idle_ms", shape.Pulse.ReadIdleMs)
	setInt("shape_max_rate_kbps", shape.Rate.MaxRateKBps)
}

func build(
	ctx context.Context,
	s *app.Settings,
	role string,
	logger logging.ContextLogger,
	eff app.Values,
) (*app.BuildResult, error) {
	cfg, wsURL, bypass, err := resolveBuild(ctx, s)
	if err != nil {
		return nil, err
	}
	if role == app.RoleServer {
		return buildServer(ctx, s, cfg, logger, eff, bypass)
	}
	return buildClient(ctx, s, cfg, wsURL, logger, bypass)
}

func resolveBuild(ctx context.Context, s *app.Settings) (Config, string, []string, error) {
	var cfg Config
	if data := s.TransportData(); len(data) > 0 {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return cfg, "", nil, err
		}
	}
	swsengine.ApplyShapeOverrides(&cfg, s.Advanced)

	cfg.ServerURL = normalizeServerURL(cfg.ServerURL)
	if strings.TrimSpace(cfg.Room) == "" {

		cfg.Room = defaultRoom
	}

	if cfg.ServerURL == "" || cfg.Room == "" || cfg.Password == "" {
		return cfg, "", nil, errors.New("sws: server_url, room and password are required")
	}
	if err := swsengine.ValidateSecureURL(cfg.ServerURL, cfg.AllowInsecureWS); err != nil {
		return cfg, "", nil, err
	}
	if cfg.UserID == "" {
		cfg.UserID = s.UserID
	}
	if cfg.UserID != "" {
		normalized, err := auth.NormalizeUserID(cfg.UserID)
		if err != nil {
			return cfg, "", nil, fmt.Errorf("sws: %w", err)
		}
		cfg.UserID = normalized
	}

	wsURL, err := swsengine.BuildWSURL(cfg.ServerURL, swsengine.RoomForUser(cfg.Room, cfg.UserID))
	if err != nil {
		return cfg, "", nil, err
	}

	bypass := []string{}
	if u, err := url.Parse(cfg.ServerURL); err == nil && u.Host != "" {
		bypass = append(bypass, u.Hostname())
		bypass = append(bypass, netdial.ResolveIPv4(ctx, u.Hostname())...)
	}
	return cfg, wsURL, bypass, nil
}

func buildClient(
	ctx context.Context,
	s *app.Settings,
	cfg Config,
	wsURL string,
	logger logging.ContextLogger,
	bypass []string,
) (*app.BuildResult, error) {
	t := swsengine.NewTransport(cfg, logger)
	t.SetRetryGate(retry.FromContext(ctx))
	secured, err := security.WrapClientTransport(t, s.EncryptionPassword, cfg.UserID, logger)
	if err != nil {
		return nil, fmt.Errorf("sws: wrap encryption: %w", err)
	}
	if strings.TrimSpace(s.EncryptionPassword) != "" {
		logger.Info("sws: XChaCha20-Poly1305 encryption enabled")
	}
	logger.Info("sws: ready (url=", wsURL, " max_msg=", secured.MaxMessageSize(),
		" batch=", cfg.Batch, " padding=", cfg.Padding, " user=", cfg.UserID, ")")

	return &app.BuildResult{
		Transport:   secured,
		BypassHosts: bypass,
	}, nil
}

func buildServer(
	ctx context.Context,
	s *app.Settings,
	cfg Config,
	logger logging.ContextLogger,
	eff app.Values,
	bypass []string,
) (*app.BuildResult, error) {
	if strings.TrimSpace(s.EncryptionPassword) == "" {
		return nil, errors.New("sws: server encryption_password is required")
	}
	registry, err := swsengine.BuildUserRegistry(cfg.Users)
	if err != nil {
		return nil, err
	}

	if cfg.Multiuser {
		srv := swsengine.NewMultiServer(cfg, logger, registry, app.Values{
			"mux_flush_ms":        eff.Int("mux_flush_ms", 20),
			"mux_flush_threshold": eff.Int("mux_flush_threshold", 12000),
		})
		srv.SetEncryptionPassword(s.EncryptionPassword)
		srv.SetExitNodeID(s.ExitNodeID)
		logger.Info("sws: multiuser server ready (room=", cfg.Room,
			" users=", len(cfg.Users), ")")
		return &app.BuildResult{
			SessionServer: srv,
			UserRegistry:  registry,
			BypassHosts:   bypass,
		}, nil
	}

	t := swsengine.NewTransport(cfg, logger)
	t.SetRetryGate(retry.FromContext(ctx))
	resolver := auth.NewRegistryPasswordResolver(registry, s.EncryptionPassword)
	secured, err := security.WrapServerTransport(t, security.ServerWrapOptions{
		Password:         s.EncryptionPassword,
		UserID:           cfg.UserID,
		ResolvePassword:  resolver,
		RequireHandshake: len(cfg.Users) > 0,
	}, logger)
	if err != nil {
		return nil, fmt.Errorf("sws: wrap encryption: %w", err)
	}
	if strings.TrimSpace(s.EncryptionPassword) != "" {
		logger.Info("sws: XChaCha20-Poly1305 encryption enabled")
	}
	logger.Info("sws: ready (max_msg=", secured.MaxMessageSize(),
		" batch=", cfg.Batch, " padding=", cfg.Padding, " user=", cfg.UserID, ")")

	return &app.BuildResult{
		Transport:    secured,
		UserRegistry: registry,
		BypassHosts:  bypass,
	}, nil
}

func validate(raw json.RawMessage) error {
	cfg := Config{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return err
		}
	}
	if strings.TrimSpace(cfg.ServerURL) == "" {
		return errors.New("sws: server_url is required")
	}
	if strings.TrimSpace(cfg.Password) == "" {
		return errors.New("sws: password is required")
	}
	return swsengine.ValidateSecureURL(cfg.ServerURL, cfg.AllowInsecureWS)
}

func buildSubscriptionConfig(p app.RouteParams) (app.Settings, error) {
	cfg := Config{
		ServerURL: app.NormalizeWSURL(p.Domain),
		Room:      routeName(p),
		Password:  p.Secret("sws_password"),
		Batch:     true,
		Padding:   true,
		UserID:    p.UserID,
		Shape:     swsengine.DefaultShape(),
	}
	if strings.TrimSpace(cfg.Password) == "" {
		return app.Settings{}, errors.New("sws: missing sws_password")
	}
	if strings.HasPrefix(cfg.ServerURL, "ws://") {
		cfg.AllowInsecureWS = true
	}
	return swsSettings(cfg, p, false)
}

func buildServerConfig(p app.RouteParams) (app.Settings, error) {
	cfg := Config{
		ServerURL: app.NormalizeWSURL(p.Domain),
		Room:      routeName(p),
		Password:  p.Secret("sws_password"),
		Batch:     true,
		Padding:   true,
		Multiuser: true,
		Users:     make([]auth.UserSpec, 0),
		Shape:     swsengine.DefaultShape(),
	}
	if strings.TrimSpace(cfg.Password) == "" {
		return app.Settings{}, errors.New("sws: missing sws_password")
	}
	if strings.HasPrefix(cfg.ServerURL, "ws://") {
		cfg.AllowInsecureWS = true
	}
	return swsSettings(cfg, p, true)
}

func swsSettings(cfg Config, p app.RouteParams, server bool) (app.Settings, error) {
	raw, err := app.MarshalTransportOptions(cfg, server)
	if err != nil {
		return app.Settings{}, err
	}
	out := app.Settings{
		Name:      p.RouteName,
		Type:      "sws",
		Transport: raw,
	}
	if !server {
		out.UserID = p.UserID
	}
	out.ExitNodeID = p.ExitNodeID
	out.EncryptionPassword = p.Secret("encryption_password")
	return out, nil
}

func routeName(p app.RouteParams) string {
	if p.RouteID > 0 || strings.TrimSpace(p.RouteName) != "" {
		return p.Namespace()
	}
	return "route"
}

func normalizeServerURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	return app.NormalizeWSURL(raw)
}

func stringField(obj map[string]any, key string) string {
	value, _ := obj[key].(string)
	return value
}

func finalizeRoute(ctx app.RouteContext, raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("sws: finalize route transport: %w", err)
	}
	room := strings.TrimSpace(stringField(obj, "room"))
	explicitRoom := room != ""
	if room == "" {
		room = ctx.Namespace()
	}
	if ctx.SubRouteID > 0 && ctx.SubRouteID != ctx.RouteID {

		if explicitRoom && room != ctx.Namespace() {
			suffix := "-m" + strconv.FormatInt(ctx.RouteID, 10) + "-" + strconv.FormatInt(ctx.SubRouteID, 10)
			if !strings.HasSuffix(room, suffix) {
				room += suffix
			}
		}
	}
	obj["room"] = room

	if serverURL := strings.TrimSpace(stringField(obj, "server_url")); serverURL != "" {
		obj["server_url"] = normalizeServerURL(serverURL)
	}
	if ctx.Role == app.RouteRoleSubscription {
		if userID := strings.TrimSpace(ctx.UserID); userID != "" {
			obj["user_id"] = userID
		}
	}
	for key, value := range obj {
		if text, ok := value.(string); ok && strings.TrimSpace(text) == "" {
			delete(obj, key)
		}
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("sws: encode finalized route transport: %w", err)
	}
	return out, nil
}
