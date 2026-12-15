package panel

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/yandex"
)

func TestYandexGeneratedLinkAndExitConfigShareSecurePipeKey(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx := context.Background()

	exitNode, err := store.CreateNode(ctx, panelstore.Node{Name: "yandex-key-exit", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	relayNode, err := store.CreateNode(ctx, panelstore.Node{Name: "yandex-key-relay", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	yandexRoute, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "yandex-key-direct", ExitNodeID: exitNode.ID, TransportType: "yandex",
		Transport: json.RawMessage(`{"hash":"0123456789abcdef0123456789abcdef"}`),
		Enabled:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	relayRoute, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "yandex-key-relay", RelayNodeID: relayNode.ID, ExitNodeID: exitNode.ID,
		TransportType: TransportRawWS,
		Transport:     json.RawMessage(`{"server_url":"https://raw.example.com","room":"yandex-key","password":"raw-key","raw_ws_password":"raw-key"}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	multiRoute, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "yandex-key-bond", TransportType: TransportMulti, MultiStrategy: MultiStrategyBond,
		SubRouteIDs: []int64{yandexRoute.ID, relayRoute.ID}, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "yandex-key-user", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	enableMobileSubscriptions(t, store)
	dir := deployE2ERenderExit(t, store, exitNode)

	loadServerTransport := func(routeID int64) json.RawMessage {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("configs/route-%d.json", routeID)))
		if err != nil {
			t.Fatalf("read server config for route %d: %v", routeID, err)
		}
		var settings app.Settings
		if err := json.Unmarshal(raw, &settings); err != nil {
			t.Fatalf("decode server config for route %d: %v", routeID, err)
		}
		return settings.Transport
	}

	t.Run("standalone", func(t *testing.T) {
		serverTransport := loadServerTransport(yandexRoute.ID)
		link := mobileLinkFor(t, api, user, "yandex", yandexRoute.Name)
		parsed := parseYandexLink(t, link)
		assertYandexSecurePipeParity(t, serverTransport, parsed.Transport, parsed)
	})

	t.Run("multi-subflow", func(t *testing.T) {
		serverTransport := nestedTransportByType(t, loadServerTransport(multiRoute.ID), "yandex")
		link := mobileLinkFor(t, api, user, TransportMulti, multiRoute.Name)
		parsed := parseYandexLink(t, link)
		clientTransport := nestedTransportByType(t, parsed.Transport, "yandex")
		assertYandexSecurePipeParity(t, serverTransport, clientTransport, parsed)
	})
}

func parseYandexLink(t *testing.T, link string) *app.Settings {
	t.Helper()
	parsed, err := app.ParseSource(link)
	if err != nil {
		t.Fatalf("parse generated link: %v", err)
	}
	return parsed
}

func nestedTransportByType(t *testing.T, raw json.RawMessage, kind string) json.RawMessage {
	t.Helper()
	var cfg struct {
		Transports []struct {
			Type      string          `json:"type"`
			Transport json.RawMessage `json:"transport"`
		} `json:"transports"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("decode multi transport: %v (%s)", err, raw)
	}
	for _, sub := range cfg.Transports {
		if sub.Type == kind {
			return sub.Transport
		}
	}
	t.Fatalf("multi transport has no %q subflow: %s", kind, raw)
	return nil
}

func transportNamespace(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var cfg struct {
		Namespace string `json:"namespace"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("decode transport namespace: %v (%s)", err, raw)
	}
	return cfg.Namespace
}

func transportUserKey(t *testing.T, raw json.RawMessage, userID string) string {
	t.Helper()
	var cfg struct {
		Users []struct {
			UserID             string `json:"user_id"`
			EncryptionPassword string `json:"encryption_password"`
		} `json:"users"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("decode transport users: %v (%s)", err, raw)
	}
	for _, user := range cfg.Users {
		if user.UserID == userID && user.EncryptionPassword != "" {
			return user.EncryptionPassword
		}
	}
	t.Fatalf("server transport has no key for user %q: %s", userID, raw)
	return ""
}

func assertYandexSecurePipeParity(t *testing.T, serverTransport, clientTransport json.RawMessage, link *app.Settings) {
	t.Helper()
	serverNamespace := transportNamespace(t, serverTransport)
	clientNamespace := transportNamespace(t, clientTransport)
	if serverNamespace == "" || serverNamespace != clientNamespace {
		t.Fatalf("namespace mismatch: server=%q client=%q\nserver=%s\nclient=%s",
			serverNamespace, clientNamespace, serverTransport, clientTransport)
	}
	if link.EncryptionPassword == "" || link.UserID == "" {
		t.Fatalf("link identity is incomplete: user=%q key=%v", link.UserID, link.EncryptionPassword != "")
	}
	serverKey := transportUserKey(t, serverTransport, link.UserID)
	if serverKey != link.EncryptionPassword {
		t.Fatalf("user key mismatch: server=%q link=%q", serverKey, link.EncryptionPassword)
	}
	serverPassword := yandex.PipePassword(serverTransport, serverKey)
	clientPassword := yandex.PipePassword(clientTransport, link.EncryptionPassword)
	if serverPassword != clientPassword {
		t.Fatalf("SecurePipe password mismatch for namespace %q", serverNamespace)
	}

	logger := logging.New("yandex-key-parity", false)
	clientRaw, serverRaw := newYandexLoopPair()
	clientPipe, err := security.WrapClientPipe(clientRaw, clientPassword, link.UserID, logger)
	if err != nil {
		t.Fatalf("client secure pipe: %v", err)
	}
	serverPipe, err := security.WrapServerPipe(serverRaw, security.ServerWrapOptions{
		Password: serverPassword,
		ResolvePassword: func(userID string) (string, error) {
			if userID != link.UserID {
				return "", security.ErrAuthentication
			}
			return serverPassword, nil
		},
		RequireHandshake: true,
	}, logger)
	if err != nil {
		t.Fatalf("server secure pipe: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := serverPipe.Start(ctx); err != nil {
		t.Fatalf("start server secure pipe: %v", err)
	}
	defer func() { _ = serverPipe.Stop(context.Background()) }()
	if err := clientPipe.Start(ctx); err != nil {
		t.Fatalf("start client secure pipe: %v", err)
	}
	defer func() { _ = clientPipe.Stop(context.Background()) }()

	if err := clientPipe.SendMessage(ctx, []byte("yandex-namespace-probe"), "probe:1"); err != nil {
		t.Fatalf("client send: %v", err)
	}
	got, err := serverPipe.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("server receive after SPV3: %v", err)
	}
	if string(got) != "yandex-namespace-probe" {
		t.Fatalf("server received %q", got)
	}
}

type yandexLoopPipe struct {
	send chan []byte
	recv chan []byte
}

func newYandexLoopPair() (*yandexLoopPipe, *yandexLoopPipe) {
	a2b := make(chan []byte, 64)
	b2a := make(chan []byte, 64)
	return &yandexLoopPipe{send: a2b, recv: b2a}, &yandexLoopPipe{send: b2a, recv: a2b}
}

func (p *yandexLoopPipe) Start(context.Context) error                 { return nil }
func (p *yandexLoopPipe) Stop(context.Context) error                  { return nil }
func (p *yandexLoopPipe) SessionID() string                           { return "yandex-loop" }
func (p *yandexLoopPipe) MaxMessageSize() int                         { return 1 << 20 }
func (p *yandexLoopPipe) DeleteMessage(context.Context, string) error { return nil }

func (p *yandexLoopPipe) SendMessage(ctx context.Context, data []byte, _ string) error {
	cp := append([]byte(nil), data...)
	select {
	case p.send <- cp:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *yandexLoopPipe) ReceiveMessage(ctx context.Context) ([]byte, error) {
	select {
	case data := <-p.recv:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

var _ transport.Pipe = (*yandexLoopPipe)(nil)
