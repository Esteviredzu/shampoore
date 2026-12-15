package panel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/provider/telemost"
	"github.com/Esteviredzu/shampoore/internal/relay"
	"github.com/Esteviredzu/shampoore/internal/testutil/livekitdocker"
	"github.com/Esteviredzu/shampoore/internal/testutil/mediachannel"
	"github.com/Esteviredzu/shampoore/internal/testutil/socks5test"
	"github.com/Esteviredzu/shampoore/internal/testutil/yandexboard"
	"github.com/Esteviredzu/shampoore/internal/transport/yandex"
	telemostraw "github.com/Esteviredzu/shampoore/internal/transport/yandex_telemost_raw"
	telemostsquares "github.com/Esteviredzu/shampoore/internal/transport/yandex_telemost_squares"
	"github.com/Esteviredzu/shampoore/mobile"
)

func freeLocalPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve local port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func subscriptionBody(t *testing.T, api *API, user panelstore.User) []byte {
	t.Helper()
	rec := perform(api.PublicHandler(), http.MethodGet, "/sub/"+user.SubToken+"?format=json", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("subscription = %d: %s", rec.Code, rec.Body.String())
	}
	return append([]byte(nil), rec.Body.Bytes()...)
}

func mobileLinkFor(t *testing.T, api *API, user panelstore.User, kind, name string) string {
	t.Helper()
	links, err := mobile.ConfigLinks(string(subscriptionBody(t, api, user)))
	if err != nil {
		t.Fatalf("mobile.ConfigLinks: %v", err)
	}
	for _, link := range strings.Split(links, "\n") {
		link = strings.TrimSpace(link)
		if link == "" {
			continue
		}
		parsed, err := app.ParseSource(link)
		if err != nil {
			t.Fatalf("parse generated link: %v", err)
		}
		if parsed.Type != kind {
			continue
		}
		if name != "" && parsed.Name != name {
			continue
		}
		return link
	}
	t.Fatalf("subscription has no %s link (name=%q)", kind, name)
	return ""
}

func waitMobileIdle(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if mobile.GetState() == mobile.StateIdle {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("mobile state = %q, want idle", mobile.GetState())
}

func mobileEcho(t *testing.T, link, label string) {
	t.Helper()
	waitMobileIdle(t)
	proxyPort := freeLocalPort(t)
	parsed, err := app.ParseSource(link)
	if err != nil {
		t.Fatalf("%s: parse link: %v", label, err)
	}
	if parsed.Advanced == nil {
		parsed.Advanced = app.NewValues()
	}
	parsed.Advanced["socks5_listen"] = fmt.Sprintf("127.0.0.1:%d", proxyPort)
	startLink, err := app.EncodeBundleLink(parsed)
	if err != nil {
		t.Fatalf("%s: encode start link: %v", label, err)
	}
	if msg := mobile.StartClient(startLink); msg != "" {
		t.Fatalf("%s: mobile.StartClient: %s", label, msg)
	}
	defer func() {
		mobile.StopClient()
		waitMobileIdle(t)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	payload := []byte(strings.Repeat(label+"-mobile-e2e-", 32))
	proxyAddr := fmt.Sprintf("127.0.0.1:%d", proxyPort)
	var lastErr error
	for {
		if ctx.Err() != nil {
			t.Fatalf("%s: mobile proxy did not carry traffic: %v", label, lastErr)
		}
		conn, err := socks5test.Dial(ctx, proxyAddr, "127.0.0.1", 80)
		if err != nil {
			lastErr = err
			time.Sleep(50 * time.Millisecond)
			continue
		}
		_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
		if _, err := conn.Write(payload); err != nil {
			lastErr = err
			_ = conn.Close()
			time.Sleep(50 * time.Millisecond)
			continue
		}
		got := make([]byte, len(payload))
		if _, err := io.ReadFull(conn, got); err != nil {
			lastErr = err
			_ = conn.Close()
			time.Sleep(50 * time.Millisecond)
			continue
		}
		_ = conn.Close()
		if string(got) != string(payload) {
			t.Fatalf("%s: echo mismatch: got %q", label, got)
		}
		return
	}
}

func startRouteExit(t *testing.T, ctx context.Context, dir string, routeID int64, logger logging.ContextLogger) func() {
	t.Helper()
	_, stop := startRawWSExit(t, ctx, dir, routeID, logger)
	return stop
}

func enableMobileSubscriptions(t *testing.T, store *panelstore.Store) {
	t.Helper()
	settings, err := store.GetSettings(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	settings.PublicDomain = "panel.example.com"
	settings.SetSubscriptionsEnabled(true)
	if _, err := store.UpdateSettings(context.Background(), settings); err != nil {
		t.Fatal(err)
	}
}

func TestMobileSubscriptionRawWS(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	relayNode, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-relay", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exitNode, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-exit", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	route, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "mobile-raw", RelayNodeID: relayNode.ID, ExitNodeID: exitNode.ID,
		TransportType: TransportRawWS,
		Transport:     json.RawMessage(`{"server_url":"http://127.0.0.1:1","room":"tunnel-1","password":"ws-pass","raw_ws_password":"ws-pass","allow_insecure_ws":true}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	password := "ws-mobile-pass"
	relayServer := relay.New(password)
	httpSrv := httptest.NewUnstartedServer(relayServer)
	httpSrv.Start()
	defer httpSrv.Close()
	route.Transport = json.RawMessage(fmt.Sprintf(
		`{"server_url":%q,"room":"tunnel-1","password":%q,"raw_ws_password":%q,"allow_insecure_ws":true}`,
		httpSrv.URL, password, password))
	if _, err := store.UpdateRoute(ctx, route); err != nil {
		t.Fatal(err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "mobile-raw", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	enableMobileSubscriptions(t, store)

	exitDir := deployE2ERenderExit(t, store, exitNode)
	logger := logging.New("mobile-raw-exit", false)
	stop := startRouteExit(t, ctx, exitDir, route.ID, logger)
	defer stop()

	mobileEcho(t, mobileLinkFor(t, api, user, TransportRawWS, ""), "raw_ws")
}

func TestMobileSubscriptionMulti(t *testing.T) {
	for _, strategy := range []struct {
		name string
		id   string
	}{
		{"bond", MultiStrategyBond},
		{"flowmux", MultiStrategyFlowMux},
	} {
		t.Run(strategy.name, func(t *testing.T) {
			testMobileMulti(t, strategy.name, strategy.id)
		})
	}
}

func testMobileMulti(t *testing.T, label, strategy string) {
	api, store, _, _ := newControlTestAPI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	relayA, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-multi-relay-a", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	relayB, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-multi-relay-b", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exitNode, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-multi-exit", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	passwordA := "mobile-multi-pass-a"
	passwordB := "mobile-multi-pass-b"
	routeA, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "mobile-multi-a", RelayNodeID: relayA.ID, ExitNodeID: exitNode.ID,
		TransportType: TransportRawWS,
		Transport:     json.RawMessage(fmt.Sprintf(`{"server_url":"http://127.0.0.1:1","room":"tunnel-a","password":%q,"raw_ws_password":%q,"allow_insecure_ws":true}`, passwordA, passwordA)),
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	routeB, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "mobile-multi-b", RelayNodeID: relayB.ID, ExitNodeID: exitNode.ID,
		TransportType: TransportRawWS,
		Transport:     json.RawMessage(fmt.Sprintf(`{"server_url":"http://localhost:2","room":"tunnel-b","password":%q,"raw_ws_password":%q,"allow_insecure_ws":true}`, passwordB, passwordB)),
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	multi, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "mobile-multi-" + label, TransportType: TransportMulti, MultiStrategy: strategy,
		SubRouteIDs: []int64{routeA.ID, routeB.ID}, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "mobile-" + label, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	enableMobileSubscriptions(t, store)

	relayServerA := relay.New(passwordA)
	httpSrvA := httptest.NewUnstartedServer(relayServerA)
	httpSrvA.Start()
	defer httpSrvA.Close()
	relayServerB := relay.New(passwordB)
	httpSrvB := httptest.NewUnstartedServer(relayServerB)
	httpSrvB.Start()
	defer httpSrvB.Close()
	withRelay := func(route panelstore.Route, serverURL, room, password string) panelstore.Route {
		route.Transport = json.RawMessage(fmt.Sprintf(
			`{"server_url":%q,"room":%q,"password":%q,"raw_ws_password":%q,"allow_insecure_ws":true}`,
			serverURL, room, password, password))
		return route
	}
	routeA = withRelay(routeA, httpSrvA.URL, "tunnel-a", passwordA)
	routeB = withRelay(routeB, httpSrvB.URL, "tunnel-b", passwordB)
	if _, err := store.UpdateRoute(ctx, routeA); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateRoute(ctx, routeB); err != nil {
		t.Fatal(err)
	}

	exitDir := deployE2ERenderExit(t, store, exitNode)
	logger := logging.New("mobile-"+label+"-exit", false)
	stop := startRouteExit(t, ctx, exitDir, multi.ID, logger)
	defer stop()

	mobileEcho(t, mobileLinkFor(t, api, user, TransportMulti, multi.Name), "multi-"+label)
}

func TestMobileSubscriptionYandex(t *testing.T) {
	board := yandexboard.New(t)
	board.Install(yandex.SetEndpointsForTest)

	api, store, _, _ := newControlTestAPI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	exitNode, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-yandex-exit", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	route, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "mobile-yandex", ExitNodeID: exitNode.ID, TransportType: "yandex",
		Transport: json.RawMessage(`{"hash":"0123456789abcdef0123456789abcdef"}`),
		Enabled:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "mobile-yandex", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	enableMobileSubscriptions(t, store)

	exitDir := deployE2ERenderExit(t, store, exitNode)
	logger := logging.New("mobile-yandex-exit", false)
	stop := startRouteExit(t, ctx, exitDir, route.ID, logger)
	defer stop()

	mobileEcho(t, mobileLinkFor(t, api, user, "yandex", ""), "yandex")
}

func TestMobileSubscriptionTelemost(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind string
	}{
		{"raw", "yandex_telemost_raw"},
		{"squares", "yandex_telemost_squares"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testMobileTelemost(t, tc.name, tc.kind)
		})
	}
}

func testMobileTelemost(t *testing.T, label, kind string) {
	broker := mediachannel.NewBroker()
	serverMedia, clientMedia := broker.Endpoints("mobile-telemost-" + label)
	var calls atomic.Int32
	var restore func()
	if kind == "yandex_telemost_raw" {
		restore = telemostraw.SetMediaRuntimeForTest(func(context.Context, telemost.Config, logging.ContextLogger) (*telemostraw.MediaRuntime, error) {
			media := serverMedia
			if calls.Add(1) > 1 {
				media = clientMedia
			}
			return &telemostraw.MediaRuntime{
				Media:             media,
				SetTransportReset: func(func()) {},
				Stop:              func(context.Context) error { return media.Close() },
			}, nil
		})
	} else {
		restore = telemostsquares.SetMediaRuntimeForTest(func(context.Context, telemost.Config, logging.ContextLogger) (*telemostsquares.MediaRuntime, error) {
			media := serverMedia
			if calls.Add(1) > 1 {
				media = clientMedia
			}
			return &telemostsquares.MediaRuntime{
				Media:             media,
				SetTransportReset: func(func()) {},
				Stop:              func(context.Context) error { return media.Close() },
			}, nil
		})
	}
	t.Cleanup(restore)

	api, store, _, _ := newControlTestAPI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	exitNode, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-telemost-exit", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	route, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "mobile-telemost-" + label, ExitNodeID: exitNode.ID, TransportType: kind,
		Transport: json.RawMessage(`{"conference_link":"https://telemost.yandex.ru/j/abc123"}`),
		Enabled:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "mobile-telemost-" + label, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	enableMobileSubscriptions(t, store)

	exitDir := deployE2ERenderExit(t, store, exitNode)
	logger := logging.New("mobile-telemost-"+label+"-exit", false)
	stop := startRouteExit(t, ctx, exitDir, route.ID, logger)
	defer stop()

	mobileEcho(t, mobileLinkFor(t, api, user, kind, ""), "telemost-"+label)
}

func TestMobileSubscriptionJellyfinDirect(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	relayNode, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-jellyfin-relay", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exitNode, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-jellyfin-exit", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	port := freeLocalPort(t)
	listen := fmt.Sprintf("127.0.0.1:%d", port)
	baseURL := "http://" + listen
	route, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "mobile-jellyfin", RelayNodeID: relayNode.ID, ExitNodeID: exitNode.ID,
		TransportType: "jellyfin",
		Transport:     json.RawMessage(fmt.Sprintf(`{"url":%q,"mode":"direct","listen":%q,"allow_insecure_http":true}`, baseURL, listen)),
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var transport map[string]any
	if err := json.Unmarshal(route.Transport, &transport); err != nil {
		t.Fatal(err)
	}
	transport["url"] = baseURL
	transport["mode"] = "direct"
	transport["listen"] = listen
	transport["allow_insecure_http"] = true
	route.Transport, err = json.Marshal(transport)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateRoute(ctx, route); err != nil {
		t.Fatal(err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "mobile-jellyfin", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	enableMobileSubscriptions(t, store)

	exitDir := deployE2ERenderExit(t, store, exitNode)
	logger := logging.New("mobile-jellyfin-exit", false)
	stop := startRouteExit(t, ctx, exitDir, route.ID, logger)
	defer stop()

	mobileEcho(t, mobileLinkFor(t, api, user, "jellyfin", ""), "jellyfin")
}

func TestMobileSubscriptionLiveKit(t *testing.T) {
	if os.Getenv("SHAMPOORE_DOCKER_E2E") == "" {
		t.Skip("set SHAMPOORE_DOCKER_E2E=1 to run the Docker LiveKit e2e")
	}
	descriptor, ok := app.DescriptorFor("livekit_datachannel")
	if !ok || descriptor.Caps.Relay == nil {
		t.Fatal("livekit_datachannel relay capability is missing")
	}
	api, store, _, _ := newControlTestAPI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	relayNode, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-livekit-relay", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exitNode, err := store.CreateNode(ctx, panelstore.Node{Name: "mobile-livekit-exit", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	httpPort := livekitdocker.FreeTCPPort(t)
	rtcTCP := livekitdocker.FreeDistinctTCPPort(t, httpPort)
	rtcUDP := livekitdocker.FreeUDPPort(t)
	signalURL := fmt.Sprintf("ws://127.0.0.1:%d", httpPort)
	route, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "mobile-livekit", RelayNodeID: relayNode.ID, ExitNodeID: exitNode.ID,
		TransportType: "livekit_datachannel",
		Transport:     json.RawMessage(fmt.Sprintf(`{"signal_url":%q}`, signalURL)),
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var transport map[string]any
	if err := json.Unmarshal(route.Transport, &transport); err != nil {
		t.Fatal(err)
	}
	apiKey, _ := transport["livekit_api_key"].(string)
	if apiKey == "" {
		apiKey, _ = transport["api_key"].(string)
	}
	apiSecret, _ := transport["livekit_api_secret"].(string)
	if apiSecret == "" {
		apiSecret, _ = transport["api_secret"].(string)
	}
	if apiKey == "" || apiSecret == "" {
		t.Fatalf("livekit route secrets were not generated: %v", transport)
	}
	asset, err := descriptor.Caps.Relay.RelayAsset(capability.RelayContext{
		NodeID: relayNode.ID, NodeName: relayNode.Name, Domain: "127.0.0.1", LocalRelay: true,
		Secrets:     map[string]string{"livekit_api_key": apiKey, "livekit_api_secret": apiSecret},
		ServiceName: "mobile-livekit",
		Ports:       []int{httpPort, rtcTCP, rtcUDP},
	})
	if err != nil {
		t.Fatalf("livekit relay asset: %v", err)
	}
	if len(asset.Files) == 0 {
		t.Fatal("livekit relay asset has no files")
	}
	livekitdocker.Start(t, asset.Files[0].Data, httpPort, rtcTCP, rtcUDP)

	user, err := store.CreateUser(ctx, panelstore.User{Name: "mobile-livekit", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	enableMobileSubscriptions(t, store)

	exitDir := deployE2ERenderExit(t, store, exitNode)
	logger := logging.New("mobile-livekit-exit", false)
	stop := startRouteExit(t, ctx, exitDir, route.ID, logger)
	defer stop()

	mobileEcho(t, mobileLinkFor(t, api, user, "livekit_datachannel", ""), "livekit")
}
