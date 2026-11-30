package yandex

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/security"
)

const testBoardHash = "0123456789abcdef0123456789abcdef"

func TestBoardBypassHostsCoverYandexDomains(t *testing.T) {
	hosts := boardBypassHosts()
	want := []string{"boards.yandex.ru", "yandex.ru"}
	for _, host := range want {
		found := false
		for _, got := range hosts {
			if got == host {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("bypass hosts %v are missing %q", hosts, host)
		}
	}
	seen := map[string]bool{}
	for _, host := range hosts {
		if seen[host] {
			t.Fatalf("duplicate bypass host %q in %v", host, hosts)
		}
		seen[host] = true
	}
}

func TestClientLinkCarriesNamespaceWithoutT64(t *testing.T) {
	settings, err := buildSubscriptionConfig(app.RouteParams{
		RouteID:            12,
		RouteName:          "yandex-route",
		UserID:             "alice",
		ExitNodeID:         "4",
		EncryptionPassword: "alice-key",
		Transport:          json.RawMessage(`{"hash":"` + testBoardHash + `"}`),
	})
	if err != nil {
		t.Fatalf("subscription config: %v", err)
	}
	link, err := app.EncodeURL(&settings)
	if err != nil {
		t.Fatalf("encode link: %v", err)
	}
	parsed, err := url.Parse(link)
	if err != nil {
		t.Fatalf("parse link: %v", err)
	}
	q := parsed.Query()
	if q.Get("t64") != "" {
		t.Fatalf("yandex link carries t64: %s", link)
	}
	if q.Get("namespace") != "route-12" {
		t.Fatalf("namespace = %q, want route-12", q.Get("namespace"))
	}
	roundTrip, err := app.ParseURL(link)
	if err != nil {
		t.Fatalf("parse link: %v", err)
	}
	var transport map[string]any
	if err := json.Unmarshal(roundTrip.Transport, &transport); err != nil {
		t.Fatal(err)
	}
	if transport["namespace"] != "route-12" {
		t.Fatalf("round-trip namespace = %v", transport["namespace"])
	}
}

func TestMultiChildNamespaceDiffersFromStandalone(t *testing.T) {
	hash := testBoardHash
	standalone, err := buildSubscriptionConfig(app.RouteParams{
		RouteID: 12, RouteName: "child",
		UserID: "alice", ExitNodeID: "4", EncryptionPassword: "alice-key",
		Transport: json.RawMessage(`{"hash":"` + hash + `"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	subflow, err := buildSubscriptionConfig(app.RouteParams{
		RouteID: 40, SubRouteID: 12, RouteName: "bond",
		UserID: "alice", ExitNodeID: "4", EncryptionPassword: "alice-key",
		Transport: json.RawMessage(`{"hash":"` + hash + `"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	var a, b map[string]any
	_ = json.Unmarshal(standalone.Transport, &a)
	_ = json.Unmarshal(subflow.Transport, &b)
	if a["namespace"] != "route-12" {
		t.Fatalf("standalone namespace = %v", a["namespace"])
	}
	if b["namespace"] != "route-40-12" {
		t.Fatalf("multi child namespace = %v", b["namespace"])
	}
}

func TestNormalizeBoardHash(t *testing.T) {
	cases := map[string]string{
		"":            "",
		testBoardHash: testBoardHash,
		"  " + strings.ToUpper(testBoardHash) + " ":             strings.ToUpper(testBoardHash),
		"https://boards.yandex.ru/guest/?hash=" + testBoardHash: testBoardHash,
		"https://boards.yandex.ru/" + testBoardHash:             testBoardHash,
		"https://boards.yandex.ru/board#hash=" + testBoardHash:  testBoardHash,
		"hash=" + testBoardHash + "&slide=1":                    testBoardHash,
		"https://boards.yandex.ru/guest/?hash=not-a-hash":       "",
	}
	for raw, want := range cases {
		if got := NormalizeBoardHash(raw); got != want {
			t.Fatalf("NormalizeBoardHash(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestClientLinkCarriesBoardHashAndPersonalKey(t *testing.T) {
	boardURL := "https://boards.yandex.ru/guest/?hash=" + testBoardHash
	settings, err := buildSubscriptionConfig(app.RouteParams{
		RouteID:            12,
		RouteName:          "yandex-route",
		UserID:             "alice",
		ExitNodeID:         "4",
		EncryptionPassword: "alice-key",
		Transport:          json.RawMessage(`{"hash":` + quote(boardURL) + `}`),
	})
	if err != nil {
		t.Fatalf("subscription config: %v", err)
	}
	if settings.EncryptionPassword != "alice-key" || settings.UserID != "alice" || settings.ExitNodeID != "4" {
		t.Fatalf("settings identity = %+v", settings)
	}
	link, err := app.EncodeURL(&settings)
	if err != nil {
		t.Fatalf("encode link: %v", err)
	}
	parsed, err := app.ParseURL(link)
	if err != nil {
		t.Fatalf("parse link: %v (%s)", err, link)
	}
	if parsed.EncryptionPassword != "alice-key" {
		t.Fatalf("link password = %q", parsed.EncryptionPassword)
	}
	var transport map[string]any
	if err := json.Unmarshal(parsed.Transport, &transport); err != nil {
		t.Fatal(err)
	}
	if transport["hash"] != testBoardHash {
		t.Fatalf("link hash = %v (%s)", transport["hash"], link)
	}
}

func TestExitConfigCarriesBoardHashAndMultiuserUsers(t *testing.T) {
	boardURL := "https://boards.yandex.ru/guest/?hash=" + testBoardHash
	settings, err := buildServerConfig(app.RouteParams{
		RouteID:            12,
		RouteName:          "yandex-route",
		ExitNodeID:         "4",
		EncryptionPassword: "exit-key",
		Transport:          json.RawMessage(`{"hash":` + quote(boardURL) + `,"multiuser":false,"users":null}`),
	})
	if err != nil {
		t.Fatalf("server config: %v", err)
	}
	patched, changed, err := app.ForceMultiuserUsers(settings.Transport, []auth.UserSpec{
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key", AllowedExits: []string{"4"}},
	})
	if err != nil {
		t.Fatalf("patch users: %v", err)
	}
	if !changed {
		t.Fatal("multiuser users were not patched")
	}
	var transport struct {
		Hash      string          `json:"hash"`
		Multiuser bool            `json:"multiuser"`
		Users     []auth.UserSpec `json:"users"`
	}
	if err := json.Unmarshal(patched, &transport); err != nil {
		t.Fatal(err)
	}
	if transport.Hash != testBoardHash {
		t.Fatalf("exit hash = %q (%s)", transport.Hash, patched)
	}
	if !transport.Multiuser || len(transport.Users) != 1 || transport.Users[0].EncryptionPassword != "alice-key" {
		t.Fatalf("exit multiuser/users = %+v", transport)
	}
}

func TestFinalizeRouteKeepsCanonicalHash(t *testing.T) {
	boardURL := "https://boards.yandex.ru/guest/?hash=" + testBoardHash
	raw := json.RawMessage(`{"hash":` + quote(boardURL) + `,"utls_profile":""}`)
	out, err := finalizeRoute(app.RouteParams{Role: app.RouteRoleSubscription}, raw)
	if err != nil {
		t.Fatal(err)
	}
	var transport map[string]any
	if err := json.Unmarshal(out, &transport); err != nil {
		t.Fatal(err)
	}
	if transport["hash"] != testBoardHash {
		t.Fatalf("finalized hash = %v (%s)", transport["hash"], out)
	}
	if _, ok := transport["utls_profile"]; ok {
		t.Fatalf("empty utls_profile was not stripped: %s", out)
	}
}

func TestNormalizeRouteTransportDropsBoardURLCopy(t *testing.T) {
	boardURL := "https://boards.yandex.ru/guest/?hash=" + testBoardHash
	raw := json.RawMessage(`{"hash":` + quote(boardURL) + `,"board_url":` + quote(boardURL) + `,"worker_batch":200}`)
	out, err := normalizeRouteTransport(raw)
	if err != nil {
		t.Fatal(err)
	}
	var transport map[string]any
	if err := json.Unmarshal(out, &transport); err != nil {
		t.Fatal(err)
	}
	if transport["hash"] != testBoardHash {
		t.Fatalf("normalized hash = %v", transport["hash"])
	}
	if _, ok := transport["board_url"]; ok {
		t.Fatalf("board_url was not removed: %s", out)
	}
	if transport["worker_batch"] != float64(200) {
		t.Fatalf("server tuning was not preserved on the route: %s", out)
	}
}

func TestBoardBypassHostsUseLiveSocketHost(t *testing.T) {
	parsed, err := url.Parse(boardsWSPath)
	if err != nil || parsed.Hostname() == "" {
		t.Fatalf("boardsWSPath = %q: %v", boardsWSPath, err)
	}
	hosts := boardBypassHosts()
	found := false
	for _, host := range hosts {
		if host == parsed.Hostname() {
			found = true
		}
	}
	if !found {
		t.Fatalf("bypass hosts %v do not include the live socket host %q", hosts, parsed.Hostname())
	}
	if strings.Contains(strings.Join(hosts, ","), "socket63") {
		t.Fatalf("stale socket63 host still present: %v", hosts)
	}
}

func TestPasswordResolverTracksSyncedUsers(t *testing.T) {
	registry, err := buildUserRegistry([]auth.UserSpec{
		{UserID: "route-12", Enabled: true, EncryptionPassword: "service-key"},
	})
	if err != nil {
		t.Fatal(err)
	}
	resolve := passwordResolverForRole("server", registry, "exit-key")
	if key, err := resolve("alice"); err == nil {
		t.Fatalf("unknown user accepted with key %q", key)
	}
	if err := registry.Replace([]auth.UserSpec{
		{UserID: "route-12", Enabled: true, EncryptionPassword: "service-key"},
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"},
	}); err != nil {
		t.Fatal(err)
	}
	if key, err := resolve("alice"); err != nil || key != "alice-key" {
		t.Fatalf("synced alice = %q, %v", key, err)
	}
}

func TestYandexPerUserSecurePipeParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	clientRaw, serverRaw := newLoopPair()
	clientPipe, err := security.WrapTransportWithIdentity(clientRaw, "alice-key", security.RoleClient, testLogger{},
		security.PipeIdentity{UserID: "alice"})
	if err != nil {
		t.Fatalf("client wrap: %v", err)
	}
	registry, err := buildUserRegistry([]auth.UserSpec{
		{UserID: "route-12", Enabled: true, EncryptionPassword: "service-key"},
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"},
	})
	if err != nil {
		t.Fatal(err)
	}
	serverPipe, err := security.WrapTransportWithIdentity(serverRaw, "exit-key", security.RoleServer, testLogger{},
		security.PipeIdentity{
			DefaultPassword: "exit-key",
			ResolvePassword: passwordResolverForRole("server", registry, "exit-key"),
		})
	if err != nil {
		t.Fatalf("server wrap: %v", err)
	}
	if err := serverPipe.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	if err := clientPipe.Start(ctx); err != nil {
		t.Fatalf("client start: %v", err)
	}
	defer func() {
		_ = clientPipe.Stop(context.Background())
		_ = serverPipe.Stop(context.Background())
	}()

	if err := clientPipe.Send(ctx, []byte("yandex-payload")); err != nil {
		t.Fatalf("client send: %v", err)
	}
	recvCtx, recvCancel := context.WithTimeout(ctx, 3*time.Second)
	defer recvCancel()
	got, err := serverPipe.Receive(recvCtx)
	if err != nil {
		t.Fatalf("server receive: %v", err)
	}
	if string(got) != "yandex-payload" {
		t.Fatalf("server received %q", got)
	}

	badRawC, badRawS := newLoopPair()
	badClient, err := security.WrapTransportWithIdentity(badRawC, "wrong-key", security.RoleClient, testLogger{},
		security.PipeIdentity{UserID: "alice"})
	if err != nil {
		t.Fatalf("bad client wrap: %v", err)
	}
	badServer, err := security.WrapTransportWithIdentity(badRawS, "exit-key", security.RoleServer, testLogger{},
		security.PipeIdentity{
			DefaultPassword: "exit-key",
			ResolvePassword: passwordResolverForRole("server", registry, "exit-key"),
		})
	if err != nil {
		t.Fatalf("bad server wrap: %v", err)
	}
	if err := badServer.Start(ctx); err != nil {
		t.Fatalf("bad server start: %v", err)
	}
	if err := badClient.Start(ctx); err != nil {
		t.Fatalf("bad client start: %v", err)
	}
	defer func() {
		_ = badClient.Stop(context.Background())
		_ = badServer.Stop(context.Background())
	}()
	if err := badClient.Send(ctx, []byte("nope")); err != nil {
		t.Fatalf("bad client send: %v", err)
	}
	badCtx, badCancel := context.WithTimeout(ctx, 2*time.Second)
	defer badCancel()
	if _, err := badServer.Receive(badCtx); !errors.Is(err, security.ErrAuthentication) {
		t.Fatalf("wrong key was not rejected: %v", err)
	}
}

type loopTransport struct {
	send chan []byte
	recv chan []byte
}

func newLoopPair() (*loopTransport, *loopTransport) {
	a2b := make(chan []byte, 64)
	b2a := make(chan []byte, 64)
	return &loopTransport{send: a2b, recv: b2a}, &loopTransport{send: b2a, recv: a2b}
}

func (l *loopTransport) Start(context.Context) error { return nil }
func (l *loopTransport) Stop(context.Context) error  { return nil }

func (l *loopTransport) Send(ctx context.Context, data []byte) error {
	cp := append([]byte(nil), data...)
	select {
	case l.send <- cp:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *loopTransport) Receive(ctx context.Context) ([]byte, error) {
	select {
	case data := <-l.recv:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (l *loopTransport) MaxMessageSize() int   { return 1 << 20 }
func (l *loopTransport) BytesDelivered() int64 { return 0 }
func (l *loopTransport) BytesAcked() int64     { return 0 }

type testLogger struct{}

func (testLogger) Trace(...any)                         {}
func (testLogger) Debug(...any)                         {}
func (testLogger) Info(...any)                          {}
func (testLogger) Warn(...any)                          {}
func (testLogger) Error(...any)                         {}
func (testLogger) Fatal(...any)                         {}
func (testLogger) Panic(...any)                         {}
func (testLogger) TraceContext(context.Context, ...any) {}
func (testLogger) DebugContext(context.Context, ...any) {}
func (testLogger) InfoContext(context.Context, ...any)  {}
func (testLogger) WarnContext(context.Context, ...any)  {}
func (testLogger) ErrorContext(context.Context, ...any) {}
func (testLogger) FatalContext(context.Context, ...any) {}
func (testLogger) PanicContext(context.Context, ...any) {}

func quote(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}
