package provisioner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	lk "github.com/Esteviredzu/shampoore/internal/provider/livekit"
	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
)

func TestLiveKitDockerEndToEnd(t *testing.T) {
	if os.Getenv("SHAMPOORE_DOCKER_E2E") == "" {
		t.Skip("set SHAMPOORE_DOCKER_E2E=1 to run the Docker LiveKit e2e")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker is not installed")
	}

	const (
		apiKey    = "e2e-key"
		apiSecret = "e2e-secret-0123456789abcdef0123456789"
	)
	httpPort := freeTCPPort(t)
	rtcTCP := freeDistinctTCPPort(t, httpPort)
	rtcUDP := freeUDPPort(t)

	descriptor, ok := app.DescriptorFor("livekit_datachannel")
	if !ok || descriptor.Caps.Relay == nil {
		t.Fatal("livekit_datachannel relay capability is missing")
	}
	asset, err := descriptor.Caps.Relay.RelayAsset(capability.RelayContext{
		NodeID: 1, NodeName: "local", Domain: "127.0.0.1", LocalRelay: true,
		Secrets:     map[string]string{"livekit_api_key": apiKey, "livekit_api_secret": apiSecret},
		ServiceName: "e2e",
		Ports:       []int{httpPort, rtcTCP, rtcUDP},
	})
	if err != nil {
		t.Fatalf("render livekit relay asset: %v", err)
	}
	if len(asset.Files) != 1 {
		t.Fatalf("livekit relay asset files = %d", len(asset.Files))
	}
	configData := asset.Files[0].Data

	configData = []byte(strings.ReplaceAll(string(configData), "use_external_ip: true", "use_external_ip: false"))
	dir := t.TempDir()
	configPath := filepath.Join(dir, "livekit.yaml")
	if err := os.WriteFile(configPath, configData, 0o600); err != nil {
		t.Fatal(err)
	}

	container := fmt.Sprintf("shampoore-livekit-e2e-%d", time.Now().UnixNano())
	t.Logf("livekit config:\n%s", configData)
	runArgs := []string{
		"run", "-d", "--name", container,
		"-p", fmt.Sprintf("127.0.0.1:%d:7880", httpPort),
		"-p", fmt.Sprintf("127.0.0.1:%d:%d", rtcTCP, rtcTCP),
		"-p", fmt.Sprintf("127.0.0.1:%d:%d/udp", rtcUDP, rtcUDP),
		"-v", configPath + ":/etc/livekit.yaml:ro",
		"livekit/livekit-server:latest", "--config", "/etc/livekit.yaml",
	}
	if out, err := exec.Command("docker", runArgs...).CombinedOutput(); err != nil {
		t.Fatalf("docker run livekit: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", container).Run()
	})
	time.Sleep(2 * time.Second)
	state, _ := exec.Command("docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}} {{.State.Error}}", container).CombinedOutput()
	t.Logf("livekit container state: %s", state)
	startupLogs, _ := exec.Command("docker", "logs", container).CombinedOutput()
	t.Logf("livekit startup logs:\n%s", startupLogs)
	waitForTCP(t, fmt.Sprintf("127.0.0.1:%d", httpPort), 90*time.Second)

	signalURL := fmt.Sprintf("ws://127.0.0.1:%d", httpPort)
	roomPrefix := "route-1"
	clientCfg := lk.Config{
		SignalURL:  signalURL,
		APIKey:     apiKey,
		APISecret:  apiSecret,
		DataTopic:  "shampoore",
		RoomPrefix: roomPrefix,
		Room:       lk.RoomForUser(roomPrefix, "alice"),
		UserID:     "alice",
		ExitNodeID: "2",
	}
	clientRaw, _ := json.Marshal(clientCfg)
	clientSettings := app.Settings{
		Type: "livekit_datachannel", Transport: clientRaw,
		UserID: "alice", ExitNodeID: "2", EncryptionPassword: "alice-key",
	}

	exitCfg := lk.Config{
		SignalURL:  signalURL,
		APIKey:     apiKey,
		APISecret:  apiSecret,
		DataTopic:  "shampoore",
		RoomPrefix: roomPrefix,
		Multiuser:  true,
		Users: []auth.UserSpec{{
			UserID: "alice", Enabled: true, EncryptionPassword: "alice-key",
			AllowedExits: []string{"2"},
		}},
	}
	exitRaw, _ := json.Marshal(exitCfg)
	exitSettings := app.Settings{
		Type: "livekit_datachannel", Transport: exitRaw,
		ExitNodeID: "2", EncryptionPassword: "exit-key",
	}

	logger := logging.New("livekit-e2e", false)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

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
		t.Fatalf("start exit: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = exitRuntime.SessionServer.Stop(stopCtx)
	}()

	clientRuntime, err := app.BuildRuntime(ctx, &clientSettings, "client", logger)
	if err != nil {
		t.Fatalf("build client runtime: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = clientRuntime.Stop(stopCtx)
	}()
	mux := tunnel.New(clientRuntime.Transport, logger, tunnel.Config{
		FlushThreshold: 12000, FlushInterval: 5 * time.Millisecond,
		UserID: "alice", ExitNodeID: "2",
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
	for i := 0; i < 120; i++ {
		stream, err = mux.OpenStream(ctx, map[string]any{"host": "echo", "port": float64(80)})
		if err == nil {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if err != nil {
		logs, _ := exec.Command("docker", "logs", container).CombinedOutput()
		t.Fatalf("open stream: %v\n--- livekit logs ---\n%s", err, logs)
	}
	defer stream.Close()

	payload := []byte("livekit-datachannel-e2e-payload")
	if _, err := stream.Write(payload); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	buf := make([]byte, len(payload))
	_ = stream.SetDeadline(time.Now().Add(30 * time.Second))
	if _, err := io.ReadFull(stream, buf); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if string(buf) != string(payload) {
		t.Fatalf("echo = %q, want %q", buf, payload)
	}
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve tcp port: %v", err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func freeDistinctTCPPort(t *testing.T, avoid int) int {
	t.Helper()
	for i := 0; i < 10; i++ {
		if port := freeTCPPort(t); port != avoid {
			return port
		}
	}
	t.Fatalf("could not reserve a tcp port distinct from %d", avoid)
	return 0
}

func freeUDPPort(t *testing.T) int {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatalf("reserve udp port: %v", err)
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).Port
}

func waitForTCP(t *testing.T, address string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		conn, err := net.DialTimeout("tcp", address, time.Second)
		if err == nil {
			_ = conn.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s: %v", address, err)
		}
		time.Sleep(300 * time.Millisecond)
	}
}
