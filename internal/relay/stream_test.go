package relay

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func streamURL(srv *httptest.Server, room string) string {
	base := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/stream"
	if room != "" {
		return base + "?room=" + room
	}
	return base
}

func dialWithProtocols(t *testing.T, url string, protocols []string) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	d := websocket.Dialer{
		Subprotocols:     protocols,
		HandshakeTimeout: 5 * time.Second,
	}
	conn, resp, err := d.Dial(url, nil)
	if err == nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	return conn, resp, err
}

func TestStreamHMACJoinsTunnelRoom(t *testing.T) {
	srv := httptest.NewServer(New("secret"))
	defer srv.Close()

	room := "room-1"
	protocols := AuthProtocols(room, "secret", time.Now())
	a, resp, err := dialWithProtocols(t, streamURL(srv, room), protocols)
	if err != nil {
		t.Fatalf("dial a: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != SubprotocolTelemetry {
		t.Fatalf("subprotocol = %q", got)
	}
	b, resp, err := dialWithProtocols(t, streamURL(srv, room), protocols)
	if err != nil {
		t.Fatalf("dial b: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != SubprotocolTelemetry {
		t.Fatalf("subprotocol = %q", got)
	}

	if err := a.WriteMessage(websocket.BinaryMessage, []byte("tunnel-frame")); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = b.SetReadDeadline(time.Now().Add(3 * time.Second))
	mt, data, err := b.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if mt != websocket.BinaryMessage || string(data) != "tunnel-frame" {
		t.Fatalf("message = %d %q", mt, data)
	}
}

func TestStreamLegacyPathAcceptsHMACToken(t *testing.T) {
	srv := httptest.NewServer(New("secret"))
	defer srv.Close()

	room := "legacy-room"
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/" + room
	conn, resp, err := dialWithProtocols(t, url, AuthProtocols(room, "secret", time.Now()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != SubprotocolTelemetry {
		t.Fatalf("subprotocol = %q", got)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, []byte("x")); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func TestStreamLegacyPathRejectsBadPassword(t *testing.T) {
	srv := httptest.NewServer(New("secret"))
	defer srv.Close()

	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/room-1"
	if _, resp, err := dialWithProtocols(t, url, nil); err == nil {
		t.Fatal("unauthenticated legacy dial succeeded")
	} else if resp == nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %v", resp)
	}
}

func TestStreamDecoyTelemetryForStrangers(t *testing.T) {
	s := New("secret")
	s.SetDecoyDir(writeDecoySite(t, map[string]string{"index.html": "<html>decoy</html>"}))
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }

	srv := httptest.NewServer(s)
	defer srv.Close()

	conn, resp, err := dialWithProtocols(t, streamURL(srv, ""), nil)
	if err != nil {
		t.Fatalf("decoy dial: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != SubprotocolTelemetry {
		t.Fatalf("decoy subprotocol = %q", got)
	}

	lower, upper := frameSizeBounds(s.Shape())
	for i, frame := range readFrames(t, conn, 4) {
		if len(frame) < lower || len(frame) > upper {
			t.Fatalf("frame %d = %d bytes outside %d..%d", i, len(frame), lower, upper)
		}
	}
}

func TestStreamWrongOrStaleTokenGetsDecoyFeed(t *testing.T) {
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }

	srv := httptest.NewServer(s)
	defer srv.Close()

	cases := map[string][]string{
		"garbage": {SubprotocolTelemetry, "v1.1.aa.deadbeef"},
		"stale":   AuthProtocols("guarded-room", "secret", time.Now().Add(-10*time.Minute)),
		"wrong":   AuthProtocols("another-room", "secret", time.Now()),
	}
	for name, protocols := range cases {
		t.Run(name, func(t *testing.T) {
			conn, resp, err := dialWithProtocols(t, streamURL(srv, "guarded-room"), protocols)
			if err == nil {
				_ = conn.Close()
				t.Fatalf("expected decoy page, got a websocket: %v", resp)
			}
			if resp == nil || resp.StatusCode != http.StatusNotFound {
				t.Fatalf("status = %v, want a decoy 404", resp)
			}
		})
	}
}
