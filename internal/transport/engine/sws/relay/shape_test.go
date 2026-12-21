package relay

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
)

func newTestServer(t *testing.T, s *Server) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return srv
}

func offlineServer(t *testing.T, shape string) *Server {
	t.Helper()
	dir := writeDecoySite(t, map[string]string{
		"index.html":    "<html>decoy</html>",
		"ws-shape.json": shape,
	})
	s := New("secret")
	s.SetDecoyDir(dir)
	return s
}

func TestSetDecoyDirLoadsShape(t *testing.T) {
	s := offlineServer(t, `{
		"version": 1,
		"batch": {"window_ms": 1},
		"padding": {"min_total_bytes": 4096, "max_extra_bytes": 64, "small_extra_bytes": 8},
		"pulse": {"ping_interval_ms": 1500, "read_idle_ms": 2500},
		"decoy": {"tick_interval_ms": 5, "tick_jitter_ms": 0},
		"rate": {"max_rate_kbps": 64, "burst_bytes": 8192}
	}`)
	shape := s.Shape()
	if shape.Batch.WindowMs != 1 || shape.Batch.MaxBytes != swsengine.Default().Batch.MaxBytes {
		t.Fatalf("batch = %+v", shape.Batch)
	}
	if shape.Padding.MinTotalBytes != 4096 || !shape.Padding.On() {
		t.Fatalf("padding = %+v", shape.Padding)
	}
	if shape.Pulse.PingIntervalMs != 1500 || shape.Pulse.ReadIdleMs != 4500 {
		t.Fatalf("pulse = %+v", shape.Pulse)
	}
	if shape.Rate.MaxRateKBps != 64 || shape.Rate.BurstBytes != 8192 {
		t.Fatalf("rate = %+v", shape.Rate)
	}
	if got := s.ShapeSource(); got == "" || got == "default" {
		t.Fatalf("shape source = %q", got)
	}
	if err := s.ShapeError(); err != nil {
		t.Fatalf("shape error = %v", err)
	}
}

func TestShapeDefaultsWithoutProfile(t *testing.T) {
	dir := writeDecoySite(t, map[string]string{"index.html": "<html>decoy</html>"})
	s := New("")
	s.SetDecoyDir(dir)
	if got, want := s.Shape().Pulse.PingIntervalMs, swsengine.Default().Pulse.PingIntervalMs; got != want {
		t.Fatalf("ping interval = %d, want %d", got, want)
	}
	if source := s.ShapeSource(); !strings.Contains(source, "embedded") {
		t.Fatalf("shape source = %q, want the embedded profile", source)
	}
}

func TestRelayUsesEmbeddedShapeByDefault(t *testing.T) {
	s := New("")
	if got, want := s.Shape(), swsengine.Default(); !reflect.DeepEqual(got, want) {
		t.Fatalf("relay default shape = %+v, want %+v", got, want)
	}
	if s.ShapeSource() == "" || s.ShapeSource() == "default" {
		t.Fatalf("shape source = %q", s.ShapeSource())
	}
}

func TestInvalidShapeFallsBackToDefaults(t *testing.T) {
	s := offlineServer(t, `{broken`)
	if err := s.ShapeError(); err == nil {
		t.Fatal("invalid profile was not reported")
	}
	if got, want := s.Shape().Batch.MaxBytes, swsengine.Default().Batch.MaxBytes; got != want {
		t.Fatalf("batch max = %d, want %d", got, want)
	}
	if s.ShapeSource() == "" {
		t.Fatal("shape source is empty")
	}
}

func getShape(t *testing.T, srv *httptest.Server, extra map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, srv.URL+shapePath, nil)
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range extra {
		req.Header.Set(key, value)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", shapePath, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", shapePath, err)
	}
	return resp, body
}

func TestShapeEndpointIsNotPublic(t *testing.T) {
	dir := writeDecoySite(t, map[string]string{
		"index.html":    "<html>terminal</html>",
		"ws-shape.json": `{"version":1}`,
	})

	cases := map[string]*Server{
		"without decoy site": New(""),
		"with decoy site":    New("secret"),
	}
	cases["with decoy site"].SetDecoyDir(dir)

	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			srv := newTestServer(t, s)
			resp, body := getShape(t, srv, nil)
			if resp.StatusCode == http.StatusOK {
				t.Fatalf("GET %s returned the profile publicly", shapePath)
			}
			if strings.Contains(string(body), "frame_version") {
				t.Fatalf("GET %s leaked profile contents: %q", shapePath, body)
			}
		})
	}
}

func TestShapeStillLoadsFromDecoyDir(t *testing.T) {
	s := offlineServer(t, `{
		"batch": {"window_ms": 1},
		"decoy": {"tick_interval_ms": 5}
	}`)
	if s.Shape().Batch.WindowMs != 1 {
		t.Fatalf("batch window = %d, want 1", s.Shape().Batch.WindowMs)
	}
	if s.Shape().Decoy.TickIntervalMs != 5 {
		t.Fatalf("tick interval = %d, want 5", s.Shape().Decoy.TickIntervalMs)
	}
}

func TestShapeEndpointRejectsNonReadMethods(t *testing.T) {
	srv := newTestServer(t, New(""))
	resp, err := http.Post(srv.URL+shapePath, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("POST %s returned 200", shapePath)
	}
}

func readFrames(t *testing.T, conn *websocket.Conn, want int) [][]byte {
	t.Helper()
	frames := make([][]byte, 0, want)
	deadline := time.Now().Add(5 * time.Second)
	for len(frames) < want {
		_ = conn.SetReadDeadline(deadline)
		kind, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		if kind != websocket.TextMessage {
			t.Fatalf("frame type = %d, want text", kind)
		}
		frames = append(frames, data)
	}
	return frames
}

func readFeedJSON(t *testing.T, conn *websocket.Conn, deadline time.Time) ([]byte, bool) {
	t.Helper()
	_ = conn.SetReadDeadline(deadline)
	kind, data, err := conn.ReadMessage()
	if err != nil {
		return nil, false
	}
	if kind != websocket.TextMessage {
		t.Fatalf("frame type = %d, want text", kind)
	}
	return bytes.TrimRight(data, " "), true
}

func TestDecoyFramesFollowShapePadding(t *testing.T) {
	s := offlineServer(t, `{
		"padding": {"min_total_bytes": 4096, "max_extra_bytes": 64, "small_extra_bytes": 8},
		"decoy": {"tick_interval_ms": 5, "tick_jitter_ms": 0, "burst_frames": 3,
			"uplink_min_bytes": 128, "uplink_max_bytes": 256}
	}`)
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, s)

	conn, _, err := dialWithProtocols(t, streamURL(srv), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	for i, frame := range readFrames(t, conn, 6) {
		if len(frame) < 4096 || len(frame) > 4096+63 {
			t.Fatalf("frame %d = %d bytes, want 4096..4159", i, len(frame))
		}
		if !json.Valid(bytes.TrimRight(frame, " ")) {
			t.Fatalf("frame %d is not valid JSON", i)
		}
	}
}

func TestDecoyCadenceComesFromShape(t *testing.T) {
	s := offlineServer(t, `{
		"padding": {"enabled": false},
		"decoy": {"tick_interval_ms": 100, "tick_jitter_ms": 10, "burst_frames": 1,
			"idle_interval_ms": 60000, "uplink_min_bytes": 32, "uplink_max_bytes": 96},
		"rate": {"max_rate_kbps": 0}
	}`)
	srv := newTestServer(t, s)

	conn, _, err := dialWithProtocols(t, streamURL(srv), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	const want = 6
	stamps := make([]time.Time, 0, want)
	sizes := make([]int, 0, want)
	for len(stamps) < want {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		kind, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if kind != websocket.TextMessage {
			t.Fatalf("frame type = %d, want text", kind)
		}
		stamps = append(stamps, time.Now())
		sizes = append(sizes, len(data))
	}
	var total time.Duration
	for i := 1; i < len(stamps); i++ {
		gap := stamps[i].Sub(stamps[i-1])
		if gap < 70*time.Millisecond || gap > 250*time.Millisecond {
			t.Fatalf("gap %d = %s outside 70..250ms", i, gap)
		}
		total += gap
	}
	average := total / time.Duration(len(stamps)-1)
	if average < 90*time.Millisecond || average > 160*time.Millisecond {
		t.Fatalf("average gap = %s, want about 100-110ms", average)
	}
	for i, size := range sizes {
		if size <= 0 {
			t.Fatalf("frame %d is empty", i)
		}
	}
}

func TestTickDelayUsesIdleInterval(t *testing.T) {
	decoy := swsengine.Decoy{TickIntervalMs: 25, TickJitterMs: 10, IdleIntervalMs: 5000}
	if got := tickDelayFor(decoy, true); got != 5*time.Second {
		t.Fatalf("silent delay = %s, want 5s", got)
	}
	for i := 0; i < 100; i++ {
		got := tickDelayFor(decoy, false)
		if got < 25*time.Millisecond || got > 35*time.Millisecond {
			t.Fatalf("active delay = %s outside 25..35ms", got)
		}
	}
}

func TestDecoyFeedRespectsRateLimit(t *testing.T) {
	s := offlineServer(t, `{
		"padding": {"min_total_bytes": 512, "max_extra_bytes": 64, "small_extra_bytes": 8},
		"decoy": {"tick_interval_ms": 1, "tick_jitter_ms": 0, "burst_frames": 2,
			"uplink_min_bytes": 128, "uplink_max_bytes": 256},
		"rate": {"max_rate_kbps": 8, "burst_bytes": 1024}
	}`)
	s.tickDelay = func() time.Duration { return time.Millisecond }
	srv := newTestServer(t, s)

	conn, _, err := dialWithProtocols(t, streamURL(srv), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	deadline := time.Now().Add(400 * time.Millisecond)
	total := 0
	frames := 0
	for time.Now().Before(deadline) {
		_ = conn.SetReadDeadline(deadline)
		_, data, err := conn.ReadMessage()
		if err != nil {
			break
		}
		total += len(data)
		frames++
	}
	if frames == 0 {
		t.Fatal("decoy feed sent nothing")
	}
	if total > 8*1024 {
		t.Fatalf("received %d bytes in 400ms at 8 KB/s: limiter is not applied", total)
	}
	if total < 512 {
		t.Fatalf("received only %d bytes; the feed looks broken", total)
	}
}

func TestDecoyReadLimitUsesShape(t *testing.T) {
	s := offlineServer(t, `{"frame": {"max_message_bytes": 1024}}`)
	s.tickDelay = func() time.Duration { return 10 * time.Millisecond }
	srv := newTestServer(t, s)

	conn, _, err := dialWithProtocols(t, streamURL(srv), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, make([]byte, 4096)); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

func TestDecoyFeedWorksWithoutDecoySite(t *testing.T) {
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, s)
	lower, upper := frameSizeBound(s.Shape())

	conn, resp, err := dialWithProtocols(t, streamURL(srv), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != swsengine.SubprotocolTelemetry {
		t.Fatalf("subprotocol = %q", got)
	}
	for i, frame := range readFrames(t, conn, 4) {
		if len(frame) < lower || len(frame) > upper {
			t.Fatalf("frame %d = %d bytes outside %d..%d", i, len(frame), lower, upper)
		}
	}
}
