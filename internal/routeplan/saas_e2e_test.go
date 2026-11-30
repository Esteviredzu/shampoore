package routeplan_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/channel/vp8"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	_ "github.com/Esteviredzu/shampoore/internal/multipipe"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const saasE2EKind = "routeplan_saas_e2e"

var saasBroker = &loopBroker{pairs: make(map[string]*loopPair)}

type saasLinkCodec struct{}

func (saasLinkCodec) DecodeQuery(q url.Values) (json.RawMessage, error) {
	return json.Marshal(map[string]string{"key": q.Get("key")})
}

func (saasLinkCodec) EncodeQuery(raw json.RawMessage, q url.Values) error {
	var cfg map[string]any
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	if key, _ := cfg["key"].(string); key != "" {
		q.Set("key", key)
	}
	return nil
}

func saasClientConfig(p app.RouteParams) (app.Settings, error) {
	raw := append(json.RawMessage(nil), p.Transport...)
	return app.Settings{
		Name:               p.RouteName,
		Type:               saasE2EKind,
		Transport:          raw,
		ExitNodeID:         p.ExitNodeID,
		UserID:             p.UserID,
		EncryptionPassword: p.EncryptionPassword,
	}, nil
}

func saasServerConfig(p app.RouteParams) (app.Settings, error) {
	var cfg map[string]json.RawMessage
	if len(p.Transport) > 0 {
		if err := json.Unmarshal(p.Transport, &cfg); err != nil {
			return app.Settings{}, err
		}
	}
	if cfg == nil {
		cfg = make(map[string]json.RawMessage)
	}
	cfg["role"] = json.RawMessage(`"server"`)
	cfg["multiuser"] = json.RawMessage(`true`)
	cfg["users"] = json.RawMessage(`[]`)
	raw, err := json.Marshal(cfg)
	if err != nil {
		return app.Settings{}, err
	}
	return app.Settings{
		Name:               p.RouteName,
		Type:               saasE2EKind,
		Transport:          raw,
		ExitNodeID:         p.ExitNodeID,
		EncryptionPassword: p.EncryptionPassword,
	}, nil
}

func buildSaaS(ctx context.Context, s *app.Settings, role string, logger logging.ContextLogger, _ app.Values) (*app.BuildResult, error) {
	var cfg struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(s.TransportData(), &cfg); err != nil {
		return nil, err
	}
	if cfg.Key == "" {
		return nil, fmt.Errorf("saas e2e: key is required")
	}
	client, server := saasBroker.endpoints(cfg.Key)
	if role != "server" {
		secured, err := security.WrapTransportWithIdentity(client, s.EncryptionPassword, security.RoleClient, logger,
			security.PipeIdentity{UserID: s.UserID})
		if err != nil {
			return nil, err
		}
		return &app.BuildResult{Transport: secured}, nil
	}
	specs := app.UsersFromTransport(s.TransportData())
	registry := auth.NewRegistry()
	if err := registry.Replace(specs); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(specs))
	for _, spec := range specs {
		ids = append(ids, spec.UserID)
	}
	securedServer, err := security.WrapTransportWithIdentity(server, s.EncryptionPassword, security.RoleServer, logger,
		security.PipeIdentity{
			DefaultPassword: s.EncryptionPassword,
			ResolvePassword: auth.NewPasswordResolver(specs, s.EncryptionPassword),
		})
	if err != nil {
		return nil, err
	}
	srv := app.NewSingleSessionServer(securedServer, logger, tunnel.Config{
		FlushThreshold: 1 << 20,
		FlushInterval:  5 * time.Millisecond,
		Registry:       registry,
	}, registry, ids)
	return &app.BuildResult{
		SessionServer: srv,
		UserRegistry:  registry,
		Provider:      &recordingProvider{},
	}, nil
}

func init() {
	err := app.RegisterDescriptor(app.Descriptor{
		Kind: saasE2EKind,
		Caps: app.Capabilities{
			Client:    app.ClientConfigFunc(saasClientConfig),
			Server:    app.ServerConfigAdapter{ExitFn: saasServerConfig, SubflowFn: saasServerConfig},
			Multiuser: app.MultiuserConfig{},
			Link:      saasLinkCodec{},
		},
		Build: buildSaaS,
	})
	if err != nil {
		panic(err)
	}
}

type recordingProvider struct {
	mu     sync.Mutex
	starts int
}

func (p *recordingProvider) Start(context.Context) error {
	p.mu.Lock()
	p.starts++
	p.mu.Unlock()
	return nil
}

func (p *recordingProvider) Stop(context.Context) error { return nil }

func (p *recordingProvider) Tunnel() *vp8.Tunnel { return nil }

func (p *recordingProvider) Starts() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.starts
}

type loopBroker struct {
	mu    sync.Mutex
	pairs map[string]*loopPair
}

type loopPair struct {
	client *loopTransport
	server *loopTransport
}

func (b *loopBroker) endpoints(key string) (*loopTransport, *loopTransport) {
	b.mu.Lock()
	defer b.mu.Unlock()
	pair := b.pairs[key]
	if pair == nil {
		clientToServer := make(chan []byte, 256)
		serverToClient := make(chan []byte, 256)
		pair = &loopPair{
			client: &loopTransport{send: clientToServer, recv: serverToClient},
			server: &loopTransport{send: serverToClient, recv: clientToServer},
		}
		b.pairs[key] = pair
	}
	return pair.client, pair.server
}

type loopTransport struct {
	send chan []byte
	recv chan []byte
}

func (t *loopTransport) Start(context.Context) error { return nil }
func (t *loopTransport) Stop(context.Context) error  { return nil }

func (t *loopTransport) Send(ctx context.Context, data []byte) error {
	copied := append([]byte(nil), data...)
	select {
	case t.send <- copied:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t *loopTransport) Receive(ctx context.Context) ([]byte, error) {
	select {
	case data := <-t.recv:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (t *loopTransport) MaxMessageSize() int   { return 1 << 20 }
func (t *loopTransport) BytesDelivered() int64 { return 0 }
func (t *loopTransport) BytesAcked() int64     { return 0 }

var _ transport.Transport = (*loopTransport)(nil)

func TestSaaSRouteWithoutRelayEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	logger := logging.New("routeplan-e2e", false)

	store, err := panelstore.Open(ctx, filepath.Join(t.TempDir(), "panel.db"),
		panelstore.WithTransportPolicy(panelstore.DescriptorPolicy{}))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	exit, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-saas", IsExit: true})
	if err != nil {
		t.Fatalf("create exit: %v", err)
	}
	transportJSON := json.RawMessage(`{
		"key":"saas-e2e",
		"board_url":"https://boards.example.com/room/42",
		"cookies":"session=abc",
		"multiuser":false,
		"role":"client"
	}`)
	created, err := store.CreateRoute(ctx, panelstore.Route{
		Name:          "saas-direct",
		ExitNodeID:    exit.ID,
		TransportType: saasE2EKind,
		Transport:     transportJSON,
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create route: %v", err)
	}
	if created.UserID != "" {
		t.Fatalf("route service user = %q, want empty", created.UserID)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "alice", Enabled: true})
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	nodes, err := store.ListNode(ctx)
	if err != nil {
		t.Fatalf("list nodes: %v", err)
	}
	nodeSet := routeplan.NewNodeSet(nodes)
	subflow := panelstore.RouteSubflow{Type: created.TransportType, Transport: created.Transport}

	clientSettings, err := routeplan.ClientSettings(created, subflow, nodeSet, routeplan.Identity{
		UserID: user.ID, EncryptionPassword: user.EncryptionPassword,
	})
	if err != nil {
		t.Fatalf("client settings: %v", err)
	}
	link, err := app.EncodeURL(&clientSettings)
	if err != nil {
		t.Fatalf("encode link: %v", err)
	}
	parsed, err := app.ParseURL(link)
	if err != nil {
		t.Fatalf("parse link: %v", err)
	}
	assertTransportField(t, parsed.Transport, "cookies", "session=abc")
	if parsed.UserID != user.ID {
		t.Fatalf("link user = %q, want %q", parsed.UserID, user.ID)
	}

	users := []auth.UserSpec{{
		UserID:             user.ID,
		Enabled:            true,
		AllowedExits:       []string{fmt.Sprintf("%d", exit.ID)},
		EncryptionPassword: user.EncryptionPassword,
	}}
	serverSettings, err := routeplan.ExitSettings(created, subflow, nodeSet, users)
	if err != nil {
		t.Fatalf("exit settings: %v", err)
	}
	var serverTransport map[string]any
	if err := json.Unmarshal(serverSettings.Transport, &serverTransport); err != nil {
		t.Fatalf("server transport: %v", err)
	}
	if serverTransport["multiuser"] != true {
		t.Fatalf("server multiuser = %v, want true", serverTransport["multiuser"])
	}
	serverUsers, _ := serverTransport["users"].([]any)
	if len(serverUsers) != 1 {
		t.Fatalf("server users = %#v, want one user", serverTransport["users"])
	}

	configPath := filepath.Join(t.TempDir(), fmt.Sprintf("route-%d.json", created.ID))
	if err := writeEnabledSettings(configPath, serverSettings); err != nil {
		t.Fatalf("write exit config: %v", err)
	}
	loadedExit, err := app.Load(configPath)
	if err != nil {
		t.Fatalf("load exit config: %v", err)
	}

	clientRuntime, err := app.BuildRuntime(ctx, parsed, "client", logger)
	if err != nil {
		t.Fatalf("client runtime: %v", err)
	}
	serverRuntime, err := app.BuildRuntime(ctx, loadedExit, "server", logger)
	if err != nil {
		t.Fatalf("server runtime: %v", err)
	}
	if serverRuntime.SessionServer == nil {
		t.Fatal("server runtime has no session server")
	}

	identityCh := make(chan string, 1)
	serverRuntime.SessionServer.SetSessionHandler(func(hctx context.Context, mux multiplexing.StreamMultiplexer) error {
		stream, err := mux.AcceptStream(hctx)
		if err != nil {
			return err
		}
		if tracker, ok := mux.(interface {
			SessionIdentity() (string, string)
		}); ok {
			userID, _ := tracker.SessionIdentity()
			identityCh <- userID
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(stream, buf); err != nil {
			return err
		}
		if _, err := stream.Write(buf); err != nil {
			return err
		}
		return stream.Close()
	})

	if err := serverRuntime.SessionServer.Start(ctx); err != nil {
		t.Fatalf("start session server: %v", err)
	}
	if err := serverRuntime.Start(ctx); err != nil {
		t.Fatalf("start server runtime: %v", err)
	}

	clientMux := tunnel.New(clientRuntime.Transport, logger, tunnel.Config{
		FlushThreshold: 1 << 20,
		FlushInterval:  5 * time.Millisecond,
		UserID:         parsed.UserID,
		ExitNodeID:     parsed.ExitNodeID,
	})
	if err := clientMux.Start(ctx); err != nil {
		t.Fatalf("start client mux: %v", err)
	}
	if err := clientRuntime.Start(ctx); err != nil {
		t.Fatalf("start client runtime: %v", err)
	}

	stream, err := clientMux.OpenStream(ctx, map[string]any{"host": "example.com", "port": 80})
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := stream.Write([]byte("ping")); err != nil {
		t.Fatalf("write: %v", err)
	}
	reply := make([]byte, 4)
	if _, err := io.ReadFull(stream, reply); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if string(reply) != "ping" {
		t.Fatalf("echo = %q", reply)
	}
	select {
	case userID := <-identityCh:
		if userID != user.ID {
			t.Fatalf("server authorized %q, want %q", userID, user.ID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server did not report the authorized identity")
	}
}

func assertTransportField(t *testing.T, raw json.RawMessage, key, want string) {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("decode transport: %v", err)
	}
	if got, _ := obj[key].(string); got != want {
		t.Fatalf("transport[%q] = %q, want %q (all=%v)", key, got, want, obj)
	}
}

func writeEnabledSettings(path string, settings app.Settings) error {
	raw, err := json.Marshal(settings)
	if err != nil {
		return err
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return err
	}
	obj["enabled"] = json.RawMessage("true")
	raw, err = json.Marshal(obj)
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o600)
}

func TestMultiRouteExitSettingsIncludeUsers(t *testing.T) {
	exit := panelstore.Node{ID: 5, Name: "exit", IsExit: true}
	route := panelstore.Route{
		ID: 9, Name: "multi-saas", ExitNodeID: exit.ID,
		TransportType: "multi", MultiStrategy: "bond",
		Transports: []panelstore.RouteSubflow{
			{Type: saasE2EKind, Transport: json.RawMessage(`{"key":"a"}`)},
			{Type: saasE2EKind, Transport: json.RawMessage(`{"key":"b"}`)},
		},
	}
	users := []auth.UserSpec{{
		UserID: "route-9", Enabled: true,
		AllowedExits: []string{fmt.Sprintf("%d", exit.ID)},
	}}
	settings, err := routeplan.MultiSettings(route, routeplan.NodeSet{exit.ID: exit}, nil, routeplan.Identity{}, users, true)
	if err != nil {
		t.Fatalf("multi settings: %v", err)
	}
	var cfg struct {
		Transports []struct {
			Transport json.RawMessage `json:"transport"`
		} `json:"transports"`
	}
	if err := json.Unmarshal(settings.Transport, &cfg); err != nil {
		t.Fatalf("decode multi transport: %v", err)
	}
	if len(cfg.Transports) != 2 {
		t.Fatalf("subflows = %d, want 2", len(cfg.Transports))
	}
	for i, sub := range cfg.Transports {
		var tr map[string]any
		if err := json.Unmarshal(sub.Transport, &tr); err != nil {
			t.Fatalf("decode subflow %d: %v", i, err)
		}
		if tr["multiuser"] != true {
			t.Fatalf("subflow %d multiuser = %v", i, tr["multiuser"])
		}
		got, _ := tr["users"].([]any)
		if len(got) != 1 {
			t.Fatalf("subflow %d users = %#v, want one user", i, tr["users"])
		}
	}
}

func TestSingleSessionSequentialPerUserKeys(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	logger := logging.New("routeplan-seq", false)

	store, err := panelstore.Open(ctx, filepath.Join(t.TempDir(), "panel.db"),
		panelstore.WithTransportPolicy(panelstore.DescriptorPolicy{}))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()
	exit, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-seq", IsExit: true})
	if err != nil {
		t.Fatalf("create exit: %v", err)
	}
	route, err := store.CreateRoute(ctx, panelstore.Route{
		Name:          "saas-sequential",
		ExitNodeID:    exit.ID,
		TransportType: saasE2EKind,
		Transport:     json.RawMessage(`{"key":"saas-seq","multiuser":false,"role":"client"}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create route: %v", err)
	}
	nodes, err := store.ListNode(ctx)
	if err != nil {
		t.Fatal(err)
	}
	nodeSet := routeplan.NewNodeSet(nodes)
	subflow := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport}

	users := []auth.UserSpec{
		{UserID: route.UserID, Enabled: true, EncryptionPassword: "service-key", AllowedExits: []string{fmt.Sprintf("%d", exit.ID)}},
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key", AllowedExits: []string{fmt.Sprintf("%d", exit.ID)}},
		{UserID: "bob", Enabled: true, EncryptionPassword: "bob-key", AllowedExits: []string{fmt.Sprintf("%d", exit.ID)}},
	}
	serverSettings, err := routeplan.ExitSettings(route, subflow, nodeSet, users)
	if err != nil {
		t.Fatalf("exit settings: %v", err)
	}
	serverRuntime, err := app.BuildRuntime(ctx, &serverSettings, "server", logger)
	if err != nil {
		t.Fatalf("server runtime: %v", err)
	}
	serverRuntime.SessionServer.SetSessionHandler(func(hctx context.Context, mux multiplexing.StreamMultiplexer) error {
		for {
			stream, err := mux.AcceptStream(hctx)
			if err != nil {
				return err
			}
			go func(st multiplexing.Stream) {
				defer st.Close()
				_, _ = io.Copy(st, st)
			}(stream)
		}
	})
	if err := serverRuntime.SessionServer.Start(ctx); err != nil {
		t.Fatalf("start session server: %v", err)
	}
	if err := serverRuntime.Start(ctx); err != nil {
		t.Fatalf("start server runtime: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = serverRuntime.Stop(stopCtx)
		_ = serverRuntime.SessionServer.Stop(stopCtx)
	}()

	run := func(userID, key string) {
		clientSettings, err := routeplan.ClientSettings(route, subflow, nodeSet, routeplan.Identity{
			UserID: userID, EncryptionPassword: key,
		})
		if err != nil {
			t.Fatalf("%s client settings: %v", userID, err)
		}
		clientRuntime, err := app.BuildRuntime(ctx, &clientSettings, "client", logger)
		if err != nil {
			t.Fatalf("%s client runtime: %v", userID, err)
		}
		clientMux := tunnel.New(clientRuntime.Transport, logger, tunnel.Config{
			FlushThreshold: 1 << 20,
			FlushInterval:  5 * time.Millisecond,
			UserID:         userID,
			ExitNodeID:     clientSettings.ExitNodeID,
		})
		if err := clientMux.Start(ctx); err != nil {
			t.Fatalf("%s client mux: %v", userID, err)
		}
		defer func() {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer stopCancel()
			_ = clientMux.Stop(stopCtx)
			_ = clientRuntime.Stop(stopCtx)
		}()
		if err := clientRuntime.Start(ctx); err != nil {
			t.Fatalf("%s client runtime start: %v", userID, err)
		}
		stream, err := clientMux.OpenStream(ctx, map[string]any{"host": "echo", "port": 80})
		if err != nil {
			t.Fatalf("%s open stream: %v", userID, err)
		}
		defer stream.Close()
		_ = stream.SetDeadline(time.Now().Add(10 * time.Second))
		payload := []byte("payload-" + userID)
		if _, err := stream.Write(payload); err != nil {
			t.Fatalf("%s write: %v", userID, err)
		}
		reply := make([]byte, len(payload))
		if _, err := io.ReadFull(stream, reply); err != nil {
			t.Fatalf("%s read: %v", userID, err)
		}
		if string(reply) != string(payload) {
			t.Fatalf("%s echo = %q", userID, reply)
		}
	}
	run("alice", "alice-key")
	run("bob", "bob-key")

	badSettings, err := routeplan.ClientSettings(route, subflow, nodeSet, routeplan.Identity{
		UserID: "alice", EncryptionPassword: "wrong-key",
	})
	if err != nil {
		t.Fatalf("bad client settings: %v", err)
	}
	badRuntime, err := app.BuildRuntime(ctx, &badSettings, "client", logger)
	if err != nil {
		t.Fatalf("bad client runtime: %v", err)
	}
	badMux := tunnel.New(badRuntime.Transport, logger, tunnel.Config{
		FlushThreshold: 1 << 20,
		FlushInterval:  5 * time.Millisecond,
		UserID:         "alice",
		ExitNodeID:     badSettings.ExitNodeID,
	})
	if err := badMux.Start(ctx); err != nil {
		t.Fatalf("bad client mux: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = badMux.Stop(stopCtx)
		_ = badRuntime.Stop(stopCtx)
	}()
	openCtx, openCancel := context.WithTimeout(ctx, 3*time.Second)
	defer openCancel()
	stream, err := badMux.OpenStream(openCtx, map[string]any{"host": "echo", "port": 80})
	if err != nil {
		return
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := stream.Write([]byte("payload")); err != nil {
		return
	}
	reply := make([]byte, 7)
	if _, err := io.ReadFull(stream, reply); err == nil {
		t.Fatal("single-session server accepted a wrong per-user key")
	}
}
