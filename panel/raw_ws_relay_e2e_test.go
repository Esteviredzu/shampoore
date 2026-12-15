package panel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/provisioner"
	"github.com/Esteviredzu/shampoore/internal/relay"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
)

func startRawWSExit(t *testing.T, ctx context.Context, dir string, routeID int64, logger logging.ContextLogger) (app.SessionServer, func()) {
	t.Helper()
	settings, err := app.Load(filepath.Join(dir, "configs", fmt.Sprintf("route-%d.json", routeID)))
	if err != nil {
		t.Fatalf("load exit config: %v", err)
	}
	rt, err := app.BuildRuntime(ctx, settings, "server", logger)
	if err != nil {
		t.Fatalf("build exit runtime: %v", err)
	}
	if rt.SessionServer == nil {
		t.Fatal("exit runtime has no session server")
	}
	rt.SessionServer.SetSessionHandler(func(hctx context.Context, mux multiplexing.StreamMultiplexer) error {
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
	if err := rt.SessionServer.Start(ctx); err != nil {
		t.Fatalf("start exit session server: %v", err)
	}
	return rt.SessionServer, func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.SessionServer.Stop(stopCtx)
		_ = rt.Stop(stopCtx)
	}
}

func dialRawWSClient(t *testing.T, ctx context.Context, link string) (multiplexing.StreamMultiplexer, func()) {
	t.Helper()
	settings, err := app.ParseURL(link)
	if err != nil {
		t.Fatalf("parse link: %v", err)
	}
	logger := logging.New("raw-ws-panel-client", false)
	rt, err := app.BuildRuntime(ctx, settings, "client", logger)
	if err != nil {
		t.Fatalf("build client runtime: %v", err)
	}
	var mux multiplexing.StreamMultiplexer
	if rt.StreamMux != nil {
		mux = rt.StreamMux
	} else {
		mux = tunnel.New(rt.Transport, logger, tunnel.Config{
			FlushThreshold: 12000,
			FlushInterval:  5 * time.Millisecond,
			UserID:         settings.UserID,
			ExitNodeID:     settings.ExitNodeID,
		})
	}
	if err := mux.Start(ctx); err != nil {
		t.Fatalf("start client mux: %v", err)
	}
	return mux, func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mux.Stop(stopCtx)
		_ = rt.Stop(stopCtx)
	}
}

func rawWSEcho(t *testing.T, ctx context.Context, mux multiplexing.StreamMultiplexer) {
	t.Helper()
	stream, err := mux.OpenStream(ctx, map[string]any{"host": "echo", "port": float64(80)})
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := stream.Write([]byte("ping")); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, 4)
	if _, err := stream.Read(buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "ping" {
		t.Fatalf("echo = %q", buf)
	}
}

func TestRawWSRelayPanelLinkAndSubscription(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	relayNode, err := store.CreateNode(ctx, panelstore.Node{Name: "relay-raw", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exitNode, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-raw", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	route, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "raw-relay", RelayNodeID: relayNode.ID, ExitNodeID: exitNode.ID,
		TransportType: TransportRawWS,
		Transport:     json.RawMessage(`{"server_url":"http://127.0.0.1:1","room":"tunnel-1","password":"ws-pass","raw_ws_password":"ws-pass","allow_insecure_ws":true}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}

	routes, _ := store.ListRoutes(ctx)
	nodes, _ := store.ListNode(ctx)
	instances, err := routeplan.RelayInstances(relayNode, routes, nodes, false)
	if err != nil || len(instances) != 1 {
		t.Fatalf("relay instances = %+v, %v", instances, err)
	}
	password := instances[0].Secrets["raw_ws_password"]
	relayServer := relay.New(password)
	httpSrv := httptest.NewUnstartedServer(relayServer)
	httpSrv.Start()
	defer httpSrv.Close()
	route.Transport = json.RawMessage(`{"server_url":"` + httpSrv.URL + `","room":"tunnel-1","password":"` + password + `","raw_ws_password":"` + password + `","allow_insecure_ws":true}`)
	if _, err := store.UpdateRoute(ctx, route); err != nil {
		t.Fatalf("update route: %v", err)
	}

	user, err := store.CreateUser(ctx, panelstore.User{Name: "bob", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	exitDir := deployE2ERenderExit(t, store, exitNode)
	logger := logging.New("raw-ws-panel-server", false)
	sink := &deployE2ELogSink{}
	logger.AddSink(sink)

	settings, err := store.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	settings.PublicDomain = "panel.example.com"
	settings.SetSubscriptionsEnabled(true)
	if _, err := store.UpdateSettings(ctx, settings); err != nil {
		t.Fatal(err)
	}
	rec := perform(api.PublicHandler(), http.MethodGet, "/sub/"+user.SubToken+"?format=json", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("subscription = %d: %s", rec.Code, rec.Body.String())
	}
	var subscribed []app.Settings
	if err := json.Unmarshal(rec.Body.Bytes(), &subscribed); err != nil {
		t.Fatal(err)
	}
	if len(subscribed) != 1 || subscribed[0].Type != TransportRawWS {
		t.Fatalf("subscription settings = %+v", subscribed)
	}
	if subscribed[0].UserID != user.ID || subscribed[0].EncryptionPassword != user.EncryptionPassword {
		t.Fatalf("subscription identity = %q/%q", subscribed[0].UserID, subscribed[0].EncryptionPassword)
	}
	subLink, err := app.EncodeURL(&subscribed[0])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(subLink, "t64=") {
		t.Fatalf("subscription link still carries t64: %s", subLink)
	}

	_, stopExit := startRawWSExit(t, ctx, exitDir, route.ID, logger)
	defer stopExit()
	subMux, stopSub := dialRawWSClient(t, ctx, subLink)
	defer stopSub()
	room := "tunnel-1-" + user.ID
	deadline := time.Now().Add(10 * time.Second)
	for relayServer.RoomSize(room) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("client and exit did not meet in %s (peers=%d)", room, relayServer.RoomSize(room))
		}
		time.Sleep(20 * time.Millisecond)
	}
	rawWSEcho(t, ctx, subMux)

	if logs := sink.String(); strings.Contains(logs, "authentication failed") || strings.Contains(logs, "undecryptable") {
		t.Fatalf("raw_ws key desync in the panel flow:\n%s", logs)
	}
}
func writeExitConfigs(t *testing.T, files []provisioner.File) string {
	t.Helper()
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

func TestRawWSSubscriptionChildAndMultiTogether(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	relayNodeA, err := store.CreateNode(ctx, panelstore.Node{Name: "relay-multi-a", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	relayNodeB, err := store.CreateNode(ctx, panelstore.Node{Name: "relay-multi-b", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exitNode, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-multi", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	const passwordA = "ws-multi-pass-a"
	const passwordB = "ws-multi-pass-b"
	routeA, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "raw-a", RelayNodeID: relayNodeA.ID, ExitNodeID: exitNode.ID,
		TransportType: TransportRawWS,
		Transport: json.RawMessage(`{"server_url":"http://127.0.0.1:1","room":"tunnel-a","password":"` +
			passwordA + `","raw_ws_password":"` + passwordA + `","allow_insecure_ws":true}`),
		Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	routeB, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "raw-b", RelayNodeID: relayNodeB.ID, ExitNodeID: exitNode.ID,
		TransportType: TransportRawWS,
		Transport: json.RawMessage(`{"server_url":"http://localhost:2","room":"tunnel-b","password":"` +
			passwordB + `","raw_ws_password":"` + passwordB + `","allow_insecure_ws":true}`),
		Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	multi, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "multi-raw", TransportType: TransportMulti, MultiStrategy: MultiStrategyBond,
		SubRouteIDs: []int64{routeA.ID, routeB.ID}, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "bob", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}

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
		t.Fatalf("update route a: %v", err)
	}
	if _, err := store.UpdateRoute(ctx, routeB); err != nil {
		t.Fatalf("update route b: %v", err)
	}
	routes := []panelstore.Route{routeA, routeB, multi}

	nodes, err := store.ListNode(ctx)
	if err != nil {
		t.Fatal(err)
	}
	users, err := store.ListUsers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	files, err := provisioner.RenderExit(exitNode, routes, nodes, provisioner.RenderOptions{
		PanelURL: "https://panel.example.com",
		Users:    users,
	})
	if err != nil {
		t.Fatalf("render exit: %v", err)
	}
	exitDir := writeExitConfigs(t, files)

	logger := logging.New("raw-ws-multi-server", false)
	sink := &deployE2ELogSink{}
	logger.AddSink(sink)
	for _, id := range []int64{routeA.ID, routeB.ID, multi.ID} {
		_, stop := startRawWSExit(t, ctx, exitDir, id, logger)
		defer stop()
	}

	settings, err := store.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	settings.PublicDomain = "panel.example.com"
	settings.SetSubscriptionsEnabled(true)
	if _, err := store.UpdateSettings(ctx, settings); err != nil {
		t.Fatal(err)
	}
	rec := perform(api.PublicHandler(), http.MethodGet, "/sub/"+user.SubToken+"?format=json", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("subscription = %d: %s", rec.Code, rec.Body.String())
	}
	var subscribed []app.Settings
	if err := json.Unmarshal(rec.Body.Bytes(), &subscribed); err != nil {
		t.Fatal(err)
	}
	if len(subscribed) != 3 {
		t.Fatalf("subscription settings = %d, want 2 standalone + 1 multi", len(subscribed))
	}

	muxes := make([]multiplexing.StreamMultiplexer, 0, len(subscribed))
	for i := range subscribed {
		if subscribed[i].UserID != user.ID || subscribed[i].EncryptionPassword != user.EncryptionPassword {
			t.Fatalf("subscription identity = %q/%q", subscribed[i].UserID, subscribed[i].EncryptionPassword)
		}
		link, err := app.EncodeURL(&subscribed[i])
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(link, "t64=") {
			t.Fatalf("subscription link carries t64: %s", link)
		}
		mux, stop := dialRawWSClient(t, ctx, link)
		defer stop()
		muxes = append(muxes, mux)
	}
	if len(muxes) != 3 {
		t.Fatalf("client muxes = %d", len(muxes))
	}

	deadline := time.Now().Add(15 * time.Second)
	waitRoom := func(server *relay.Server, room string) {
		t.Helper()
		for server.RoomSize(room) < 2 {
			if time.Now().After(deadline) {
				t.Fatalf("room %s did not get both peers (peers=%d)", room, server.RoomSize(room))
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitRoom(relayServerA, "tunnel-a-"+user.ID)
	waitRoom(relayServerB, "tunnel-b-"+user.ID)
	waitRoom(relayServerA, "tunnel-a-m"+itoa(multi.ID)+"-"+itoa(routeA.ID)+"-"+user.ID)
	waitRoom(relayServerB, "tunnel-b-m"+itoa(multi.ID)+"-"+itoa(routeB.ID)+"-"+user.ID)
	for _, mux := range muxes {
		rawWSEcho(t, ctx, mux)
	}
	if logs := sink.String(); strings.Contains(logs, "authentication failed") || strings.Contains(logs, "undecryptable") {
		t.Fatalf("raw_ws key desync in the child+multi flow:\n%s", logs)
	}
}
