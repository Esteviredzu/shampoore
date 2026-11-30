package livekitdocker

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func Start(t *testing.T, config []byte, httpPort, rtcTCP, rtcUDP int) (string, func()) {
	t.Helper()
	if os.Getenv("SHAMPOORE_DOCKER_E2E") == "" {
		t.Skip("set SHAMPOORE_DOCKER_E2E=1 to run the Docker LiveKit e2e")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker is not installed")
	}
	config = []byte(strings.ReplaceAll(string(config), "use_external_ip: true", "use_external_ip: false"))
	dir := t.TempDir()
	configPath := filepath.Join(dir, "livekit.yaml")
	if err := os.WriteFile(configPath, config, 0o600); err != nil {
		t.Fatalf("write livekit config: %v", err)
	}
	container := fmt.Sprintf("shampoore-livekit-e2e-%d", time.Now().UnixNano())
	args := []string{
		"run", "-d", "--name", container,
		"-p", fmt.Sprintf("127.0.0.1:%d:7880", httpPort),
		"-p", fmt.Sprintf("127.0.0.1:%d:%d", rtcTCP, rtcTCP),
		"-p", fmt.Sprintf("127.0.0.1:%d:%d/udp", rtcUDP, rtcUDP),
		"-v", configPath + ":/etc/livekit.yaml:ro",
		"livekit/livekit-server:latest", "--config", "/etc/livekit.yaml",
	}
	if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("docker run livekit: %v\n%s", err, out)
	}
	cleanup := func() { _ = exec.Command("docker", "rm", "-f", container).Run() }
	t.Cleanup(cleanup)
	waitForTCP(t, container, fmt.Sprintf("127.0.0.1:%d", httpPort), 90*time.Second)
	return fmt.Sprintf("ws://127.0.0.1:%d", httpPort), cleanup
}

func FreeTCPPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve tcp port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func FreeUDPPort(t *testing.T) int {
	t.Helper()
	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve udp port: %v", err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}

func FreeDistinctTCPPort(t *testing.T, avoid int) int {
	t.Helper()
	for i := 0; i < 20; i++ {
		if port := FreeTCPPort(t); port != avoid {
			return port
		}
	}
	t.Fatalf("could not reserve a TCP port different from %d", avoid)
	return 0
}

func waitForTCP(t *testing.T, container, addr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	logs, _ := exec.Command("docker", "logs", container).CombinedOutput()
	t.Fatalf("livekit did not listen on %s: %s", addr, logs)
}
