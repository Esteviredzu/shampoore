package relay

import (
	"encoding/json"
	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFeedFrameRendersInThePageContract(t *testing.T) {
	shape := swsengine.Default()
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, s)

	conn, _, err := dialWithProtocols(t, streamURL(srv), []string{swsengine.SubprotocolTelemetry})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	for _, frame := range readFrames(t, conn, 6) {
		if len(frame) > shape.Frame.MaxFrameBytes {
			t.Fatalf("frame %d bytes exceeds max_frame_bytes %d", len(frame), shape.Frame.MaxFrameBytes)
		}
		trimmed := strings.TrimRight(string(frame), " ")
		var payload map[string]any
		if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
			t.Fatalf("frame is not parseable by the page: %v", err)
		}
		if payload["type"] != "tick" {
			t.Fatalf("type = %v", payload["type"])
		}

		_, hasTickers := payload["tickers"]
		_, hasNews := payload["news"]
		if !hasTickers && !hasNews {
			t.Fatalf("tick carries neither tickers nor news: %v", payload)
		}

		if strings.ContainsAny(trimmed[len(trimmed)-1:], "0123456789abcdefABCDEF") {
			continue
		}
	}
}

func TestDecoySiteIsServedByTheRelay(t *testing.T) {
	dir := decoySiteFromRepo(t)
	s := New("secret")
	s.SetDecoyDir(dir)
	srv := newTestServer(t, s)

	cases := []struct {
		path string
		want string
	}{
		{"/", "PulseMarkets"},
		{"/style.css", "--"},
		{"/app.js", "telemetry.v1"},
	}
	for _, c := range cases {
		resp, err := http.Get(srv.URL + c.path)
		if err != nil {
			t.Fatalf("GET %s: %v", c.path, err)
		}
		body := readAll(t, resp)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d", c.path, resp.StatusCode)
		}
		if !strings.Contains(body, c.want) {
			t.Fatalf("GET %s does not contain %q", c.path, c.want)
		}
	}

	resp, err := http.Get(srv.URL + shapePath)
	if err != nil {
		t.Fatalf("GET %s: %v", shapePath, err)
	}
	body := readAll(t, resp)
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusOK && strings.Contains(body, "frame_version") {
		t.Fatalf("the wire profile leaked: %q", body)
	}
}

func decoySiteFromRepo(t *testing.T) string {
	t.Helper()

	root, err := filepath.Abs(filepath.Join("..", "..", "..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve module root: %v", err)
	}
	dir := filepath.Join(root, "decoys", "sws")
	if _, err := os.Stat(filepath.Join(dir, "index.html")); err != nil {
		t.Skipf("the shipped site is not available: %v", err)
	}
	return dir
}

func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()
	var sb strings.Builder
	buf := make([]byte, 32<<10)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			sb.Write(buf[:n])
		}
		if err != nil {
			return sb.String()
		}
		if sb.Len() > 4<<20 {
			return sb.String()
		}
	}
}

func TestBrowserRendersLiveTicks(t *testing.T) {
	if _, err := exec.LookPath("chromium"); err != nil {
		t.Skip("chromium is not installed")
	}
	dir := decoySiteFromRepo(t)

	s := New("secret")
	s.SetDecoyDir(dir)
	s.tickDelay = func() time.Duration { return 20 * time.Millisecond }
	srv := httptest.NewServer(s)
	defer srv.Close()

	out, err := exec.Command("chromium",
		"--headless=new",
		"--disable-gpu",
		"--no-sandbox",
		"--disable-dev-shm-usage",
		"--virtual-time-budget=6000",
		"--dump-dom",
		srv.URL+"/",
	).Output()
	if err != nil {
		t.Skipf("chromium run failed: %v", err)
	}
	dom := string(out)

	if !strings.Contains(dom, "LIVE STREAM") {
		t.Fatalf("the page never reached the live state:\n%s", truncate(dom, 2000))
	}
	if strings.Contains(dom, "CONNECTING") {
		t.Fatalf("the page is still connecting after the feed started")
	}

	if strings.Contains(dom, `data-field="price">—<`) {
		t.Fatalf("no quote was rendered:\n%s", truncate(dom, 2000))
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
