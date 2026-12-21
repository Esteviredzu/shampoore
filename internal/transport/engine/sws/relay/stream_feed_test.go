package relay

import (
	"encoding/json"
	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type feedTick struct {
	Type    string `json:"type"`
	TS      int64  `json:"ts"`
	Tickers map[string]struct {
		Price     float64 `json:"price"`
		Change24h float64 `json:"change24h"`
	} `json:"tickers"`
	News []struct {
		Time     string `json:"time"`
		Source   string `json:"source"`
		Title    string `json:"title"`
		Category string `json:"category"`
	} `json:"news"`
}

func decodeTick(t *testing.T, frame []byte) feedTick {
	t.Helper()
	var tick feedTick
	if err := json.Unmarshal([]byte(strings.TrimRight(string(frame), " ")), &tick); err != nil {
		t.Fatalf("frame is not parseable JSON: %v (%q)", err, frame)
	}
	return tick
}

func TestUnauthenticatedStreamServesLiveTicks(t *testing.T) {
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

	sawTicker := false
	sawNews := false
	for _, frame := range readFrames(t, conn, 8) {
		tick := decodeTick(t, frame)
		if tick.Type != "tick" {
			t.Fatalf("type = %q, want tick", tick.Type)
		}
		if tick.TS <= 0 {
			t.Fatalf("ts = %d", tick.TS)
		}
		if len(tick.Tickers) > 0 {
			sawTicker = true
			for symbol, quote := range tick.Tickers {
				if quote.Price <= 0 {
					t.Fatalf("%s price = %v", symbol, quote.Price)
				}
			}
		}
		for _, item := range tick.News {
			if strings.TrimSpace(item.Title) == "" {
				t.Fatal("news item without a title")
			}
			sawNews = true
		}
	}
	if !sawTicker {
		t.Fatal("the feed never reported a quote")
	}

	_ = sawNews
}

func TestFeedSessionDoesNotJoinATunnelRoom(t *testing.T) {
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, s)

	conn, _, err := dialWithProtocols(t, streamURL(srv), []string{swsengine.SubprotocolTelemetry})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	readFrames(t, conn, 2)
	for _, room := range []string{"", "room-1", "base"} {
		if size := s.RoomSize(room); size != 0 {
			t.Fatalf("room %q size = %d, want 0", room, size)
		}
	}
}

func TestStreamIgnoresRoomQueryWithoutToken(t *testing.T) {
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, s)

	url := "ws" + strings.TrimPrefix(srv.URL, "http") + streamPath + "?room=room-1"
	conn, resp, err := dialWithProtocols(t, url, []string{swsengine.SubprotocolTelemetry})
	if err != nil {

		if resp == nil || resp.StatusCode == http.StatusOK {
			t.Fatalf("unexpected dial result: %v", err)
		}
		return
	}
	if size := s.RoomSize("room-1"); size != 0 {
		t.Fatalf("an unauthenticated room query joined the tunnel (size=%d)", size)
	}
	_ = conn
}

func TestSilentProbeReceivesTheFeed(t *testing.T) {
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, s)

	d := websocket.Dialer{Subprotocols: []string{swsengine.SubprotocolTelemetry}, HandshakeTimeout: 5 * time.Second}
	conn, resp, err := d.Dial(streamURL(srv), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d", resp.StatusCode)
	}

	time.Sleep(swsengine.HelloReadTimeout + 200*time.Millisecond)

	for i, frame := range readFrames(t, conn, 3) {
		if tick := decodeTick(t, frame); tick.Type != "tick" {
			t.Fatalf("frame %d type = %q", i, tick.Type)
		}
	}
}

func TestHelloPromotesToTunnelAndStopsTheFeed(t *testing.T) {
	server := New("secret")
	server.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, server)

	conn := dialTunnel(t, srv, "room-1", "secret")
	waitForRoomSize(t, server, "room-1", 1, 3*time.Second)

	_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			break
		}
		if strings.Contains(string(data), `"type":"tick"`) {
			t.Fatalf("the feed kept writing after the tunnel took over: %q", data)
		}
	}
}

func TestUnauthenticatedHelloFallsBackToTheFeed(t *testing.T) {
	s := New("secret")
	s.tickDelay = func() time.Duration { return 5 * time.Millisecond }
	srv := newTestServer(t, s)

	conn, _, err := dialWithProtocols(t, streamURL(srv), []string{swsengine.SubprotocolTelemetry})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	hello, err := swsengine.EncodeHello("room-1", "wrong-password", time.Now())
	if err != nil {
		t.Fatalf("encode hello: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, hello); err != nil {
		t.Fatalf("write hello: %v", err)
	}

	for i, frame := range readFrames(t, conn, 3) {
		if tick := decodeTick(t, frame); tick.Type != "tick" {
			t.Fatalf("frame %d type = %q", i, tick.Type)
		}
	}
	if size := s.RoomSize("room-1"); size != 0 {
		t.Fatalf("an unauthenticated hello joined the tunnel (size=%d)", size)
	}
}

func TestPasswordlessRelayAcceptsAnyHello(t *testing.T) {
	server := New("")
	srv := newTestServer(t, server)

	conn, _, err := dialWithProtocols(t, streamURL(srv), []string{swsengine.SubprotocolTelemetry})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	hello, err := swsengine.EncodeHello("open-room", "", time.Now())
	if err != nil {
		t.Fatalf("encode hello: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, hello); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	waitForRoomSize(t, server, "open-room", 1, 3*time.Second)
}
