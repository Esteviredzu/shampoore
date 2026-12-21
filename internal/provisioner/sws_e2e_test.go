package provisioner

import (
	"context"
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/sws/relay"
)

func TestSWSRelayEndToEnd(t *testing.T) {
	rs := relay.New("ws-pass")
	srv := httptest.NewServer(rs)
	defer srv.Close()

	exit := panelstore.Node{
		ID: 2, Name: "exit", IsExit: true, NodeSecret: "exit-secret",
		GeneratedSecrets: secretsFor("exit"),
	}
	relayNode := panelstore.Node{
		ID: 1, Name: "relay", IsRelay: true, NodeSecret: "relay-secret",
		GeneratedSecrets: secretsFor("relay"),
	}
	nodes := []panelstore.Node{relayNode, exit}
	route := panelstore.Route{
		ID: 10, Name: "raw-relay", RelayNodeID: relayNode.ID, ExitNodeID: exit.ID,
		TransportType: TransportSWS,
		Transport: json.RawMessage(`{"server_url":"http://` + strings.TrimPrefix(srv.URL, "http://") +
			`","room":"tunnel-1","password":"ws-pass","sws_password":"ws-pass","allow_insecure_ws":true}`),
		Enabled: true,
	}
	routes := []panelstore.Route{route}

	relayResult, err := RenderRelayPlan(relayNode, RenderOptions{Routes: routes, Nodes: nodes})
	if err != nil {
		t.Fatalf("render relay: %v", err)
	}
	relayFiles := fileMap(relayResult.Files)
	caddy := string(relayFiles["Caddyfile"].Data)
	if !strings.Contains(caddy, "reverse_proxy 127.0.0.1:8787") {
		t.Fatalf("Caddyfile has no relay-route-10 upstream:\n%s", caddy)
	}
	compose := string(relayFiles["docker-compose.yml"].Data)
	for _, want := range []string{"relay-route-10:", "-listen", ":8787", "-password", "ws-pass", "./decoy/relay-route-10"} {
		if !strings.Contains(compose, want) {
			t.Fatalf("relay compose missing %q:\n%s", want, compose)
		}
	}
	instances, err := routeplan.RelayInstances(relayNode, routes, nodes, false)
	if err != nil {
		t.Fatalf("relay instances: %v", err)
	}
	if len(instances) != 1 || instances[0].ServiceName != "relay-route-10" || len(instances[0].Ports) != 1 || instances[0].Ports[0] != 8787 {
		t.Fatalf("relay instances = %+v", instances)
	}
	if instances[0].SignalHostPort() != 8787 {
		t.Fatalf("signal host port = %d", instances[0].SignalHostPort())
	}
	localResult, err := RenderRelayPlan(relayNode, RenderOptions{Routes: routes, Nodes: nodes, LocalRelay: true})
	if err != nil {
		t.Fatalf("render local relay: %v", err)
	}
	localCompose := string(fileMap(localResult.Files)["docker-compose.yml"].Data)
	if !strings.Contains(localCompose, `"127.0.0.1:8787:8787"`) {
		t.Fatalf("local relay does not publish 127.0.0.1:8787:\n%s", localCompose)
	}

	users := []panelstore.User{
		{ID: "route-10", Name: "service", IsService: true, Enabled: true, EncryptionPassword: "service-key", AllowedRouteIDs: []int64{route.ID}},
		{ID: "alice", Name: "Alice", Enabled: true, EncryptionPassword: "alice-key", AllowedRouteIDs: []int64{route.ID}},
	}
	exitFiles, err := RenderExit(exit, routes, nodes, RenderOptions{PanelURL: "https://panel.example.com", Users: users})
	if err != nil {
		t.Fatalf("render exit: %v", err)
	}
	configFile, ok := fileMap(exitFiles)["configs/route-10.json"]
	if !ok {
		t.Fatal("exit config route-10.json was not rendered")
	}
	var exitSettings app.Settings
	if err := json.Unmarshal(configFile.Data, &exitSettings); err != nil {
		t.Fatalf("decode exit settings: %v", err)
	}

	nodesByID := routeplan.NewNodeSet(nodes)
	subflow := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport, RelayNodeID: route.RelayNodeID}
	clientSettings, err := routeplan.ClientSettings(route, subflow, nodesByID, routeplan.Identity{
		UserID: "alice", EncryptionPassword: "alice-key",
	})
	if err != nil {
		t.Fatalf("client settings: %v", err)
	}
	encoded, err := app.EncodeURL(&clientSettings)
	if err != nil {
		t.Fatalf("encode link: %v", err)
	}
	parsed, err := app.ParseURL(encoded)
	if err != nil {
		t.Fatalf("parse link: %v", err)
	}
	clientSettings = *parsed

	logger := logging.New("raw-ws-e2e", false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	clientRuntime, err := app.BuildRuntime(ctx, &clientSettings, "client", logger)
	if err != nil {
		t.Fatalf("build client runtime: %v", err)
	}
	exitRuntime, err := app.BuildRuntime(ctx, &exitSettings, "server", logger)
	if err != nil {
		t.Fatalf("build exit runtime: %v", err)
	}
	if exitRuntime.SessionServer == nil {
		t.Fatal("exit runtime has no session server")
	}
	exitRuntime.SessionServer.SetSessionHandler(func(sctx context.Context, mux multiplexing.StreamMultiplexer) error {
		for {
			stream, acceptErr := mux.AcceptStream(sctx)
			if acceptErr != nil {
				return acceptErr
			}
			go func(s multiplexing.Stream) {
				defer s.Close()
				_, _ = io.Copy(s, s)
			}(stream)
		}
	})
	if err := exitRuntime.SessionServer.Start(ctx); err != nil {
		t.Fatalf("start exit session server: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = exitRuntime.SessionServer.Stop(stopCtx)
	}()

	mux := tunnel.New(clientRuntime.Transport, logger, tunnel.Config{
		FlushThreshold: 12000,
		FlushInterval:  5 * time.Millisecond,
		UserID:         "alice",
		ExitNodeID:     "2",
	})
	if err := mux.Start(ctx); err != nil {
		t.Fatalf("start client mux: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = mux.Stop(stopCtx)
	}()

	var stream multiplexing.Stream
	for i := 0; i < 100; i++ {
		stream, err = mux.OpenStream(ctx, map[string]any{"host": "echo", "port": float64(80)})
		if err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()

	payload := []byte("raw-ws-relay-e2e-payload")
	if _, err := stream.Write(payload); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	buf := make([]byte, len(payload))
	_ = stream.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.ReadFull(stream, buf); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if string(buf) != string(payload) {
		t.Fatalf("echo = %q, want %q", buf, payload)
	}
	if rs.RoomSize("tunnel-1-alice") < 2 {
		t.Fatalf("relay room tunnel-1-alice has %d peers, want 2", rs.RoomSize("tunnel-1-alice"))
	}
}
