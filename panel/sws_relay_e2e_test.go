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
	"github.com/Esteviredzu/shampoore/internal/multipipe/stagger"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/provisioner"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/sws/relay"
)

func startSWSExit(t *testing.T, ctx context.Context, dir string, routeID int64, logger logging.ContextLogger) (app.SessionServer, func()) {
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

func dialSWSClient(t *testing.T, ctx context.Context, link string) (multiplexing.StreamMultiplexer, func()) {
	t.Helper()
	settings, err := app.ParseURL(link)
	if err != nil {
		t.Fatalf("parse link: %v", err)
	}
	logger := logging.New("raw-ws-panel-client", false)
	if debug := os.Getenv("SWS_E2E_DEBUG"); debug != "" {
		logger.AddSink(&deployE2ELogSink{})
	}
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

type roomPeaks map[string]int

func watchRoomPeaks(ctx context.Context, a, b *relay.Server, rooms ...string) roomPeaks {
	peaks := make(roomPeaks, len(rooms))
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			for _, room := range rooms {
				size := a.RoomSize(room)
				if other := b.RoomSize(room); other > size {
					size = other
				}
				if size > peaks[room] {
					peaks[room] = size
				}
			}
		}
	}()
	return peaks
}

func waitEcho(t *testing.T, ctx context.Context, mux multiplexing.StreamMultiplexer, label string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		if err := echoOnce(ctx, mux); err == nil {
			return
		} else {
			last = err
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: context done while waiting for echo: %v", label, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatalf("%s: echo never succeeded: %v", label, last)
}

func echoOnce(ctx context.Context, mux multiplexing.StreamMultiplexer) error {
	stream, err := mux.OpenStream(ctx, map[string]any{"host": "echo", "port": float64(80)})
	if err != nil {
		return err
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := stream.Write([]byte("ping")); err != nil {
		return err
	}
	buf := make([]byte, 4)
	if _, err := stream.Read(buf); err != nil {
		return err
	}
	if string(buf) != "ping" {
		return fmt.Errorf("echo = %q", buf)
	}
	return nil
}

func swsEcho(t *testing.T, ctx context.Context, mux multiplexing.StreamMultiplexer) {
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

func TestSWSRelayPanelLinkAndSubscription(t *testing.T) {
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
		TransportType: TransportSWS,
		Transport:     json.RawMessage(`{"server_url":"http://127.0.0.1:1","room":"tunnel-1","password":"ws-pass","sws_password":"ws-pass","allow_insecure_ws":true}`),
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
	password := instances[0].Secrets["sws_password"]
	relayServer := relay.New(password)
	httpSrv := httptest.NewUnstartedServer(relayServer)
	httpSrv.Start()
	defer httpSrv.Close()
	route.Transport = json.RawMessage(`{"server_url":"` + httpSrv.URL + `","room":"tunnel-1","password":"` + password + `","sws_password":"` + password + `","allow_insecure_ws":true}`)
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
	if len(subscribed) != 1 || subscribed[0].Type != TransportSWS {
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

	_, stopExit := startSWSExit(t, ctx, exitDir, route.ID, logger)
	defer stopExit()
	subMux, stopSub := dialSWSClient(t, ctx, subLink)
	defer stopSub()
	room := "tunnel-1-" + user.ID
	deadline := time.Now().Add(10 * time.Second)
	for relayServer.RoomSize(room) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("client and exit did not meet in %s (peers=%d)", room, relayServer.RoomSize(room))
		}
		time.Sleep(20 * time.Millisecond)
	}
	swsEcho(t, ctx, subMux)

	if logs := sink.String(); strings.Contains(logs, "authentication failed") || strings.Contains(logs, "undecryptable") {
		t.Fatalf("sws key desync in the panel flow:\n%s", logs)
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

func TestSWSSubscriptionChildAndMultiTogether(t *testing.T) {

	prevStep, prevMin, prevMax := stagger.Step, stagger.JitterMin, stagger.JitterMax
	stagger.Step, stagger.JitterMin, stagger.JitterMax = 0, 0, 0
	t.Cleanup(func() {
		stagger.Step, stagger.JitterMin, stagger.JitterMax = prevStep, prevMin, prevMax
	})

	api, store, _, _ := newControlTestAPI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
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
		TransportType: TransportSWS,
		Transport: json.RawMessage(`{"server_url":"http://127.0.0.1:1","room":"tunnel-a","password":"` +
			passwordA + `","sws_password":"` + passwordA + `","allow_insecure_ws":true}`),
		Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	routeB, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "raw-b", RelayNodeID: relayNodeB.ID, ExitNodeID: exitNode.ID,
		TransportType: TransportSWS,
		Transport: json.RawMessage(`{"server_url":"http://localhost:2","room":"tunnel-b","password":"` +
			passwordB + `","sws_password":"` + passwordB + `","allow_insecure_ws":true}`),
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
			`{"server_url":%q,"room":%q,"password":%q,"sws_password":%q,"allow_insecure_ws":true}`,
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
		_, stop := startSWSExit(t, ctx, exitDir, id, logger)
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
		mux, stop := dialSWSClient(t, ctx, link)
		defer stop()
		muxes = append(muxes, mux)
	}
	if len(muxes) != 3 {
		t.Fatalf("client muxes = %d", len(muxes))
	}

	peaks := watchRoomPeaks(ctx, relayServerA, relayServerB,
		"tunnel-a-"+user.ID,
		"tunnel-b-"+user.ID,
		"tunnel-a-m"+itoa(multi.ID)+"-"+itoa(routeA.ID)+"-"+user.ID,
		"tunnel-b-m"+itoa(multi.ID)+"-"+itoa(routeB.ID)+"-"+user.ID,
	)
	for i, mux := range muxes {
		waitEcho(t, ctx, mux, fmt.Sprintf("mux %d", i))
	}

	for _, want := range []struct {
		server *relay.Server
		room   string
	}{
		{relayServerA, "tunnel-a-" + user.ID},
		{relayServerB, "tunnel-b-" + user.ID},
		{relayServerA, "tunnel-a-m" + itoa(multi.ID) + "-" + itoa(routeA.ID) + "-" + user.ID},
		{relayServerB, "tunnel-b-m" + itoa(multi.ID) + "-" + itoa(routeB.ID) + "-" + user.ID},
	} {
		if want.server.RoomSize(want.room) == 0 && peaks[want.room] == 0 {
			t.Fatalf("relay never saw room %s (rooms=%v)", want.room, want.server.RoomNames())
		}
	}
	if logs := sink.String(); strings.Contains(logs, "authentication failed") || strings.Contains(logs, "undecryptable") {
		t.Fatalf("sws key desync in the panel flow:\n%s", logs)
	}
}
