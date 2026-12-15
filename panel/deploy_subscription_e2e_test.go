package panel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/provisioner"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const (
	deployE2EKind  = "deploy_e2e_loop"
	deployE2EKindB = "deploy_e2e_loop_b"
)

type deployE2EConfig struct {
	Key       string          `json:"key"`
	UserID    string          `json:"user_id,omitempty"`
	Multiuser bool            `json:"multiuser,omitempty"`
	Users     []auth.UserSpec `json:"users,omitempty"`
}

type deployE2ELinkCodec struct{}

func (deployE2ELinkCodec) DecodeQuery(q url.Values) (json.RawMessage, error) {
	return json.Marshal(deployE2EConfig{Key: q.Get("key")})
}

func (deployE2ELinkCodec) EncodeQuery(raw json.RawMessage, q url.Values) error {
	var cfg deployE2EConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return err
		}
	}
	if cfg.Key != "" {
		q.Set("key", cfg.Key)
	}
	return nil
}

func init() {
	for _, kind := range []string{deployE2EKind, deployE2EKindB} {
		if err := app.RegisterDescriptor(deployE2EDescriptor(kind)); err != nil {
			panic(err)
		}
	}
}

func deployE2EDescriptor(kind string) app.Descriptor {
	return app.Descriptor{
		Kind:        kind,
		DisplayName: "Deploy E2E Loop",
		Defaults:    app.NewValues(),
		Caps: app.Capabilities{
			Client:    app.ClientConfigFunc(func(p app.RouteParams) (app.Settings, error) { return deployE2EClientConfig(kind, p) }),
			Server:    app.ServerConfigAdapter{ExitFn: func(p app.RouteParams) (app.Settings, error) { return deployE2EServerConfig(kind, p) }, SubflowFn: func(p app.RouteParams) (app.Settings, error) { return deployE2EServerConfig(kind, p) }},
			Multiuser: app.MultiuserConfig{},
			Link:      deployE2ELinkCodec{},
		},
		Validate: func(raw json.RawMessage) error {
			var cfg deployE2EConfig
			if len(raw) > 0 {
				if err := json.Unmarshal(raw, &cfg); err != nil {
					return err
				}
			}
			if strings.TrimSpace(cfg.Key) == "" {
				return fmt.Errorf("deploy e2e: key is required")
			}
			return nil
		},
		Build:         deployE2EBuild,
		FinalizeRoute: deployE2EFinalize,
	}
}

func deployE2EClientConfig(kind string, p app.RouteParams) (app.Settings, error) {
	var cfg deployE2EConfig
	if len(p.Transport) > 0 {
		if err := json.Unmarshal(p.Transport, &cfg); err != nil {
			return app.Settings{}, err
		}
	}
	if strings.TrimSpace(cfg.Key) == "" {
		return app.Settings{}, fmt.Errorf("deploy e2e: key is required")
	}
	if strings.TrimSpace(cfg.UserID) == "" {
		cfg.UserID = strings.TrimSpace(p.UserID)
	}
	raw, err := json.Marshal(deployE2EConfig{Key: cfg.Key, UserID: cfg.UserID})
	if err != nil {
		return app.Settings{}, err
	}
	return app.Settings{
		Name:               p.RouteName,
		Type:               kind,
		Transport:          raw,
		ExitNodeID:         p.ExitNodeID,
		EncryptionPassword: p.EncryptionPassword,
	}, nil
}

func deployE2EServerConfig(kind string, p app.RouteParams) (app.Settings, error) {
	var cfg deployE2EConfig
	if len(p.Transport) > 0 {
		if err := json.Unmarshal(p.Transport, &cfg); err != nil {
			return app.Settings{}, err
		}
	}
	if strings.TrimSpace(cfg.Key) == "" {
		return app.Settings{}, fmt.Errorf("deploy e2e: key is required")
	}
	raw, err := json.Marshal(deployE2EConfig{Key: cfg.Key, Multiuser: true, Users: []auth.UserSpec{}})
	if err != nil {
		return app.Settings{}, err
	}
	return app.Settings{
		Name:               p.RouteName,
		Type:               kind,
		Transport:          raw,
		ExitNodeID:         p.ExitNodeID,
		EncryptionPassword: p.EncryptionPassword,
	}, nil
}

func deployE2EFinalize(ctx app.RouteContext, raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	if ctx.Role == app.RouteRoleSubscription {
		if userID := strings.TrimSpace(ctx.UserID); userID != "" {
			obj["user_id"] = userID
		}
	}
	return json.Marshal(obj)
}

func deployE2EBuild(
	ctx context.Context,
	s *app.Settings,
	role string,
	logger logging.ContextLogger,
	_ app.Values,
) (*app.BuildResult, error) {
	var cfg deployE2EConfig
	if data := s.TransportData(); len(data) > 0 {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(cfg.Key) == "" {
		return nil, fmt.Errorf("deploy e2e: key is required")
	}
	if role != "server" {
		userID := strings.TrimSpace(cfg.UserID)
		if userID == "" {
			userID = strings.TrimSpace(s.UserID)
		}
		if userID == "" {
			return nil, fmt.Errorf("deploy e2e: user_id is required")
		}
		key := strings.TrimSpace(s.EncryptionPassword)
		if key == "" {
			return nil, fmt.Errorf("deploy e2e: encryption_password is required")
		}
		raw := deployE2EBroker().endpoint(cfg.Key+"|"+userID, true)
		secured, err := security.WrapTransportWithIdentity(raw, key, security.RoleClient, logger,
			security.PipeIdentity{UserID: userID})
		if err != nil {
			return nil, err
		}
		return &app.BuildResult{Transport: secured}, nil
	}
	registry := auth.NewRegistry()
	if err := registry.Replace(cfg.Users); err != nil {
		return nil, fmt.Errorf("deploy e2e: users: %w", err)
	}
	return &app.BuildResult{
		SessionServer: newDeployE2EServer(cfg.Key, cfg.Users, registry, logger, s.ExitNodeID),
		UserRegistry:  registry,
	}, nil
}

type deployE2EBrokerState struct {
	mu    sync.Mutex
	pairs map[string][2]*deployE2EConn
}

var (
	deployE2EBrokerOnce  sync.Once
	deployE2EBrokerValue *deployE2EBrokerState
)

func deployE2EBroker() *deployE2EBrokerState {
	deployE2EBrokerOnce.Do(func() {
		deployE2EBrokerValue = &deployE2EBrokerState{pairs: make(map[string][2]*deployE2EConn)}
	})
	return deployE2EBrokerValue
}

func (b *deployE2EBrokerState) endpoint(key string, client bool) *deployE2EConn {
	b.mu.Lock()
	defer b.mu.Unlock()
	pair, ok := b.pairs[key]
	if !ok {
		a2b := make(chan []byte, 128)
		b2a := make(chan []byte, 128)
		pair = [2]*deployE2EConn{
			{send: a2b, recv: b2a},
			{send: b2a, recv: a2b},
		}
		b.pairs[key] = pair
	}
	if client {
		return pair[0]
	}
	return pair[1]
}

type deployE2EConn struct {
	send chan []byte
	recv chan []byte
}

func (c *deployE2EConn) Start(context.Context) error { return nil }
func (c *deployE2EConn) Stop(context.Context) error  { return nil }

func (c *deployE2EConn) Send(ctx context.Context, data []byte) error {
	cp := append([]byte(nil), data...)
	select {
	case c.send <- cp:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *deployE2EConn) Receive(ctx context.Context) ([]byte, error) {
	select {
	case data := <-c.recv:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *deployE2EConn) MaxMessageSize() int   { return 1 << 20 }
func (c *deployE2EConn) BytesDelivered() int64 { return 0 }
func (c *deployE2EConn) BytesAcked() int64     { return 0 }

type deployE2EServer struct {
	key        string
	users      []auth.UserSpec
	registry   *auth.UserRegistry
	logger     logging.ContextLogger
	exitNodeID string

	mu       sync.Mutex
	handler  app.SessionHandler
	sink     app.SessionTransportSink
	sessions []*app.SingleSessionServer
	started  bool
	cancel   context.CancelFunc
}

func newDeployE2EServer(key string, users []auth.UserSpec, registry *auth.UserRegistry, logger logging.ContextLogger, exitNodeID string) *deployE2EServer {
	return &deployE2EServer{key: key, users: users, registry: registry, logger: logger, exitNodeID: exitNodeID}
}

func (s *deployE2EServer) SetSessionHandler(handler app.SessionHandler) {
	s.mu.Lock()
	s.handler = handler
	for _, child := range s.sessions {
		child.SetSessionHandler(handler)
	}
	s.mu.Unlock()
}

func (s *deployE2EServer) SetTransportSink(sink app.SessionTransportSink) {
	s.mu.Lock()
	s.sink = sink
	for _, child := range s.sessions {
		child.SetTransportSink(sink)
	}
	s.mu.Unlock()
}

func (s *deployE2EServer) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return nil
	}
	sessionCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.started = true
	handler := s.handler
	sink := s.sink
	sessions := make([]*app.SingleSessionServer, 0, len(s.users))
	for _, spec := range s.users {
		userID := strings.TrimSpace(spec.UserID)
		key := strings.TrimSpace(spec.EncryptionPassword)
		if userID == "" || key == "" {
			continue
		}
		raw := deployE2EBroker().endpoint(s.key+"|"+userID, false)
		secured, err := security.WrapTransportWithIdentity(raw, key, security.RoleServer, s.logger,
			security.PipeIdentity{UserID: userID})
		if err != nil {
			cancel()
			s.started = false
			s.mu.Unlock()
			return err
		}
		child := app.NewSingleSessionServer(secured, s.logger, tunnel.Config{
			FlushThreshold: 12000,
			FlushInterval:  5 * time.Millisecond,
			Registry:       s.registry,
			ExitNodeID:     s.exitNodeID,
		}, s.registry, []string{userID})
		child.SetSessionHandler(handler)
		child.SetTransportSink(sink)
		sessions = append(sessions, child)
	}
	s.sessions = sessions
	s.mu.Unlock()

	for i, child := range sessions {
		if err := child.Start(sessionCtx); err != nil {
			for j := i - 1; j >= 0; j-- {
				_ = sessions[j].Stop(context.Background())
			}
			cancel()
			s.mu.Lock()
			s.started = false
			s.mu.Unlock()
			return err
		}
	}
	return nil
}

func (s *deployE2EServer) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	s.started = false
	cancel := s.cancel
	s.cancel = nil
	sessions := append([]*app.SingleSessionServer(nil), s.sessions...)
	s.sessions = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	for i := len(sessions) - 1; i >= 0; i-- {
		_ = sessions[i].Stop(ctx)
	}
	return nil
}

var _ app.SessionServer = (*deployE2EServer)(nil)
var _ app.AggregableSession = (*deployE2EServer)(nil)

type deployE2ELogSink struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *deployE2ELogSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *deployE2ELogSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func deployE2ERenderExit(t *testing.T, store *panelstore.Store, exit panelstore.Node) string {
	t.Helper()
	ctx := context.Background()
	routes, err := store.ListRoutes(ctx)
	if err != nil {
		t.Fatalf("list routes: %v", err)
	}
	nodes, err := store.ListNode(ctx)
	if err != nil {
		t.Fatalf("list nodes: %v", err)
	}
	users, err := store.ListUsers(ctx)
	if err != nil {
		t.Fatalf("list users: %v", err)
	}
	onExit := make([]panelstore.Route, 0, len(routes))
	for _, route := range routes {
		if route.ExitNodeID == exit.ID {
			onExit = append(onExit, route)
		}
	}
	files, err := provisioner.RenderExit(exit, onExit, nodes, provisioner.RenderOptions{
		PanelURL: "https://panel.example.com",
		Users:    users,
	})
	if err != nil {
		t.Fatalf("render exit: %v", err)
	}
	dir := t.TempDir()
	for _, file := range files {
		if !strings.HasPrefix(file.Name, "configs/") {
			continue
		}
		path := filepath.Join(dir, file.Name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, file.Data, 0o600); err != nil {
			t.Fatalf("write %s: %v", file.Name, err)
		}
	}
	return dir
}

func deployE2EWithRun(raw json.RawMessage, run string) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return raw
	}
	deployE2EAddRun(value, run)
	out, err := json.Marshal(value)
	if err != nil {
		return raw
	}
	return out
}

func deployE2EAddRun(value any, run string) {
	switch v := value.(type) {
	case map[string]any:
		if key, ok := v["key"].(string); ok && key != "" {
			v["key"] = key + "|" + run
		}
		for _, item := range v {
			deployE2EAddRun(item, run)
		}
	case []any:
		for _, item := range v {
			deployE2EAddRun(item, run)
		}
	}
}

func deployE2EExchange(t *testing.T, ctx context.Context, clientSettings *app.Settings, exitDir string, routeID int64) {
	t.Helper()
	serverSettings, err := app.Load(filepath.Join(exitDir, "configs", fmt.Sprintf("route-%d.json", routeID)))
	if err != nil {
		t.Fatalf("load exit config: %v", err)
	}

	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	clientSettings.Transport = deployE2EWithRun(clientSettings.Transport, run)
	serverSettings.Transport = deployE2EWithRun(serverSettings.Transport, run)
	logger := logging.New("deploy-e2e", false)
	sink := &deployE2ELogSink{}
	logger.AddSink(sink)

	clientRt, err := app.BuildRuntime(ctx, clientSettings, "client", logger)
	if err != nil {
		t.Fatalf("client runtime: %v", err)
	}
	serverRt, err := app.BuildRuntime(ctx, serverSettings, "server", logger)
	if err != nil {
		t.Fatalf("server runtime: %v", err)
	}
	if serverRt.SessionServer == nil {
		t.Fatal("server runtime has no session server")
	}

	serverRt.SessionServer.SetSessionHandler(func(hctx context.Context, mux multiplexing.StreamMultiplexer) error {
		for {
			stream, err := mux.AcceptStream(hctx)
			if err != nil {
				if hctx.Err() != nil {
					return nil
				}
				return err
			}
			go func(st multiplexing.Stream) {
				defer st.Close()
				_, _ = io.Copy(st, st)
			}(stream)
		}
	})
	if err := serverRt.SessionServer.Start(ctx); err != nil {
		t.Fatalf("start session server: %v", err)
	}
	if err := serverRt.Start(ctx); err != nil {
		t.Fatalf("start server runtime: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = serverRt.Stop(stopCtx)
		_ = serverRt.SessionServer.Stop(stopCtx)
	}()

	var mux multiplexing.StreamMultiplexer
	if clientRt.StreamMux != nil {
		mux = clientRt.StreamMux
	} else {
		mux = tunnel.New(clientRt.Transport, logger, tunnel.Config{
			FlushThreshold: 1 << 20,
			FlushInterval:  5 * time.Millisecond,
			UserID:         clientSettings.UserID,
			ExitNodeID:     clientSettings.ExitNodeID,
		})
	}
	if err := mux.Start(ctx); err != nil {
		t.Fatalf("start client mux: %v", err)
	}
	if err := clientRt.Start(ctx); err != nil {
		t.Fatalf("start client runtime: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = clientRt.Stop(stopCtx)
		_ = mux.Stop(stopCtx)
	}()

	stream, err := mux.OpenStream(ctx, map[string]any{"host": "echo", "port": 80})
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(15 * time.Second))
	payload := []byte("deploy-link-e2e-payload")
	if _, err := stream.Write(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, got); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo = %q, want %q", got, payload)
	}
	if logs := sink.String(); strings.Contains(logs, "message authentication failed") || strings.Contains(logs, "undecryptable message") {
		t.Fatalf("key desync detected:\n%s", logs)
	}
}

func TestDeployLinkE2ESingleRoute(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx := context.Background()
	suffix := strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))

	exit, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-" + suffix, IsExit: true})
	if err != nil {
		t.Fatalf("create exit: %v", err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "alice", Enabled: true})
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	route, err := store.CreateRoute(ctx, panelstore.Route{
		Name:          "single-" + suffix,
		ExitNodeID:    exit.ID,
		TransportType: deployE2EKind,
		Transport:     json.RawMessage(fmt.Sprintf(`{"key":%q}`, "single-"+suffix)),
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create route: %v", err)
	}
	exitDir := deployE2ERenderExit(t, store, exit)

	settings, err := store.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	settings.PublicDomain = "panel.example.com"
	settings.SetSubscriptionsEnabled(true)
	if _, err := store.UpdateSettings(ctx, settings); err != nil {
		t.Fatalf("update settings: %v", err)
	}
	rec := perform(api.PublicHandler(), http.MethodGet, "/sub/"+user.SubToken+"?format=json", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("subscription = %d: %s", rec.Code, rec.Body.String())
	}
	var list []app.Settings
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	var subscribed *app.Settings
	for i := range list {
		if list[i].Type == deployE2EKind {
			subscribed = &list[i]
			break
		}
	}
	if subscribed == nil {
		t.Fatalf("subscription has no %s route: %s", deployE2EKind, rec.Body.String())
	}
	if subscribed.UserID != user.ID || subscribed.EncryptionPassword != user.EncryptionPassword {
		t.Fatalf("subscription identity = %q/%q, want %q/%q",
			subscribed.UserID, subscribed.EncryptionPassword, user.ID, user.EncryptionPassword)
	}
	deployE2EExchange(t, ctx, subscribed, exitDir, route.ID)
}

func TestDeployLinkE2EMultiRoute(t *testing.T) {
	for _, strategy := range []string{"bond", "flowmux"} {
		strategy := strategy
		t.Run(strategy, func(t *testing.T) {
			api, store, _, _ := newControlTestAPI(t)
			ctx := context.Background()
			suffix := strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))

			exit, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-" + suffix, IsExit: true})
			if err != nil {
				t.Fatalf("create exit: %v", err)
			}
			child := func(name, kind string) panelstore.Route {
				route, err := store.CreateRoute(ctx, panelstore.Route{
					Name:          name + "-" + suffix,
					ExitNodeID:    exit.ID,
					TransportType: kind,
					Transport:     json.RawMessage(fmt.Sprintf(`{"key":%q}`, name+"-"+suffix)),
					Enabled:       true,
				})
				if err != nil {
					t.Fatalf("create %s: %v", name, err)
				}
				return route
			}
			first := child("child-a", deployE2EKind)
			second := child("child-b", deployE2EKindB)
			multi, err := store.CreateRoute(ctx, panelstore.Route{
				Name:          "multi-" + suffix,
				TransportType: "multi",
				MultiStrategy: strategy,
				SubRouteIDs:   []int64{first.ID, second.ID},
				Enabled:       true,
			})
			if err != nil {
				t.Fatalf("create multi: %v", err)
			}
			if multi.ExitNodeID != exit.ID {
				t.Fatalf("multi exit = %d, want %d", multi.ExitNodeID, exit.ID)
			}
			user, err := store.CreateUser(ctx, panelstore.User{Name: "alice", Enabled: true})
			if err != nil {
				t.Fatalf("create user: %v", err)
			}
			exitDir := deployE2ERenderExit(t, store, exit)

			settings, err := store.GetSettings(ctx)
			if err != nil {
				t.Fatal(err)
			}
			settings.PublicDomain = "panel.example.com"
			settings.SetSubscriptionsEnabled(true)
			if _, err := store.UpdateSettings(ctx, settings); err != nil {
				t.Fatalf("update settings: %v", err)
			}
			rec := perform(api.PublicHandler(), http.MethodGet, "/sub/"+user.SubToken+"?format=json", "", nil)
			if rec.Code != http.StatusOK {
				t.Fatalf("subscription = %d: %s", rec.Code, rec.Body.String())
			}
			var list []app.Settings
			if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
				t.Fatal(err)
			}
			var subscribed *app.Settings
			for i := range list {
				if list[i].Type == "multi" && list[i].Name == multi.Name {
					subscribed = &list[i]
					break
				}
			}
			if subscribed == nil {
				t.Fatalf("subscription has no multi route: %s", rec.Body.String())
			}
			if subscribed.UserID != user.ID || subscribed.EncryptionPassword != user.EncryptionPassword {
				t.Fatalf("multi subscription identity = %q/%q", subscribed.UserID, subscribed.EncryptionPassword)
			}
			deployE2EExchange(t, ctx, subscribed, exitDir, multi.ID)
		})
	}
}

var _ transport.Transport = (*deployE2EConn)(nil)
