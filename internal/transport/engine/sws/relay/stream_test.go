package relay

import (
	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func streamURL(srv *httptest.Server) string {
	return "ws" + strings.TrimPrefix(srv.URL, "http") + streamPath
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

func dialTunnel(t *testing.T, srv *httptest.Server, room, password string) *websocket.Conn {
	t.Helper()
	conn, resp, err := dialWithProtocols(t, streamURL(srv), []string{swsengine.SubprotocolTelemetry})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != swsengine.SubprotocolTelemetry {
		t.Fatalf("subprotocol = %q", got)
	}
	hello, err := swsengine.EncodeHello(room, password, time.Now())
	if err != nil {
		t.Fatalf("encode hello: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, hello); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	return conn
}

func TestStreamHelloJoinsTunnelRoom(t *testing.T) {
	server := New("secret")
	srv := httptest.NewServer(server)
	defer srv.Close()

	a := dialTunnel(t, srv, "room-1", "secret")
	waitForRoomSize(t, server, "room-1", 1, 3*time.Second)

	b := dialTunnel(t, srv, "room-1", "secret")
	waitForRoomSize(t, server, "room-1", 2, 3*time.Second)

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

func TestStreamOffersOnlyTelemetrySubprotocol(t *testing.T) {
	if got := swsengine.AuthProtocols("room-1", "secret", time.Now()); len(got) != 1 || got[0] != swsengine.SubprotocolTelemetry {
		t.Fatalf("protocols = %v", got)
	}
}

func TestStreamWithoutHelloServesTheFeed(t *testing.T) {
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, s)

	conn, resp, err := dialWithProtocols(t, streamURL(srv), []string{swsengine.SubprotocolTelemetry})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != swsengine.SubprotocolTelemetry {
		t.Fatalf("subprotocol = %q", got)
	}
	for i, frame := range readFrames(t, conn, 4) {
		if !strings.Contains(string(frame), `"type":"tick"`) {
			t.Fatalf("frame %d is not a tick: %q", i, frame)
		}
	}
	if size := s.RoomSize("room-1"); size != 0 {
		t.Fatalf("a feed session joined a tunnel room (size=%d)", size)
	}
}

func TestStreamGarbageHelloKeepsTheFeed(t *testing.T) {
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, s)

	conn, _, err := dialWithProtocols(t, streamURL(srv), []string{swsengine.SubprotocolTelemetry})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"hello","room":"room-1","token":"v1.1.aa.deadbeef"}`)); err != nil {
		t.Fatalf("write: %v", err)
	}
	for i, frame := range readFrames(t, conn, 3) {
		if !strings.Contains(string(frame), `"type":"tick"`) {
			t.Fatalf("frame %d is not a tick: %q", i, frame)
		}
	}
	if size := s.RoomSize("room-1"); size != 0 {
		t.Fatalf("an unauthenticated hello joined the room (size=%d)", size)
	}
}

func TestStreamLegacyQueryRoomStillWorks(t *testing.T) {
	server := New("secret")
	srv := httptest.NewServer(server)
	defer srv.Close()

	url := "ws" + strings.TrimPrefix(srv.URL, "http") + streamPath + "?room=legacy-room"
	conn, resp, err := dialWithProtocols(t, url, swsengine.LegacyAuthProtocols("legacy-room", "secret", time.Now()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != swsengine.SubprotocolTelemetry {
		t.Fatalf("subprotocol = %q", got)
	}
	waitForRoomSize(t, server, "legacy-room", 1, 3*time.Second)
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

	conn, resp, err := dialWithProtocols(t, streamURL(srv), nil)
	if err != nil {
		t.Fatalf("decoy dial: %v", err)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != swsengine.SubprotocolTelemetry {
		t.Fatalf("decoy subprotocol = %q", got)
	}

	lower, upper := frameSizeBound(s.Shape())
	for i, frame := range readFrames(t, conn, 4) {
		if len(frame) < lower || len(frame) > upper {
			t.Fatalf("frame %d = %d bytes outside %d..%d", i, len(frame), lower, upper)
		}
	}
}

func TestStreamWrongOrStaleTokenGetsTheFeed(t *testing.T) {
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }

	srv := httptest.NewServer(s)
	defer srv.Close()

	cases := map[string][]byte{
		"garbage": []byte(`{"type":"hello","room":"guarded-room","token":"v1.1.aa.deadbeef"}`),
		"stale":   mustHello(t, "guarded-room", "secret", time.Now().Add(-10*time.Minute)),

		"wrong": mustHelloRaw(t, "guarded-room", swsengine.BuildAuthToken("another-room", "secret", time.Now())),
	}
	for name, hello := range cases {
		t.Run(name, func(t *testing.T) {
			conn, _, err := dialWithProtocols(t, streamURL(srv), []string{swsengine.SubprotocolTelemetry})
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			if err := conn.WriteMessage(websocket.TextMessage, hello); err != nil {
				t.Fatalf("write hello: %v", err)
			}

			for i, frame := range readFrames(t, conn, 2) {
				if !strings.Contains(string(frame), `"type":"tick"`) {
					t.Fatalf("frame %d is not a tick: %q", i, frame)
				}
			}
			if size := s.RoomSize("guarded-room"); size != 0 {
				t.Fatalf("a rejected hello joined the room (size=%d)", size)
			}
		})
	}
}

func mustHelloRaw(t *testing.T, room, token string) []byte {
	t.Helper()
	data, err := swsengine.EncodeHelloFrame(swsengine.HelloFrame{Type: swsengine.HelloType, Room: room, Token: token})
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	return data
}

func mustHello(t *testing.T, room, password string, now time.Time) []byte {
	t.Helper()
	frame := swsengine.HelloFrame{Type: swsengine.HelloType, Room: room, Token: swsengine.BuildAuthToken(room, password, now)}
	data, err := swsengine.EncodeHelloFrame(frame)
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	return data
}
