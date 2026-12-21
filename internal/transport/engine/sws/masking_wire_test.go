package sws

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestDownlinkFramesAreTextJSON(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var kinds []int
		for {
			kind, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			kinds = append(kinds, kind)

			if kind != websocket.TextMessage {
				t.Errorf("uplink frame type = %d, want text", kind)
				return
			}
			if _, isHello := ParseHello(data); isHello {
				continue
			}
			frame := encodeFrame([][]byte{[]byte("pong-data")}, false, true, shapeDefaults.Padding)
			_ = conn.WriteMessage(websocket.TextMessage, wrapDownlink(frame))
		}
	}))
	defer srv.Close()

	tr := newTestTransport(srv.URL, false)
	cancel := startTransport(t, tr)
	defer cancel()
	defer stopWithTimeout(t, tr)

	waitActive(t, tr)
	if err := tr.Send(context.Background(), []byte("ping-data")); err != nil {
		t.Fatalf("send: %v", err)
	}

	recvCtx, recvCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer recvCancel()
	msg, err := tr.Receive(recvCtx)
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	if !bytes.Equal(msg, []byte("pong-data")) {
		t.Fatalf("decoded payload = %q", msg)
	}
}

func TestWrapDownlinkHidesTheFrameMagic(t *testing.T) {
	frame := encodeFrame([][]byte{[]byte("payload")}, true, true, shapeDefaults.Padding)
	wrapped := wrapDownlink(frame)

	if bytes.Contains(wrapped, []byte("SWFT")) {
		t.Fatalf("the wire body exposes the frame magic: %q", wrapped)
	}
	if !json.Valid(bytes.TrimRight(wrapped, " ")) {
		t.Fatalf("the wire body is not valid JSON: %q", wrapped)
	}
	var envelope frameEnvelope
	if err := json.Unmarshal(bytes.TrimRight(wrapped, " "), &envelope); err != nil {
		t.Fatalf("parse envelope: %v", err)
	}
	if envelope.Type != "tick" {
		t.Fatalf("envelope type = %q, want tick", envelope.Type)
	}
	if envelope.TS <= 0 {
		t.Fatalf("envelope ts = %d", envelope.TS)
	}

	decoded, ok := unwrapDownlink(wrapped)
	if !ok {
		t.Fatal("the envelope did not unwrap")
	}
	if !bytes.Equal(decoded, frame) {
		t.Fatal("the unwrapped frame differs from the input")
	}
}

func TestUnwrapDownlinkPassesThroughRawFrames(t *testing.T) {
	raw := encodeFrame([][]byte{[]byte("legacy")}, false, false, shapeDefaults.Padding)
	if _, ok := unwrapDownlink(raw); ok {
		t.Fatal("a bare frame was treated as an envelope")
	}
	if _, ok := unwrapDownlink([]byte("not json at all")); ok {
		t.Fatal("arbitrary text was treated as an envelope")
	}
}

func TestWrapDownlinkUsesThePaddingProfile(t *testing.T) {
	minBytes := shapeDefaults.Padding.MinTotalBytes
	maxExtra := shapeDefaults.Padding.MaxExtraBytes
	small := encodeFrame([][]byte{[]byte("x")}, false, true, shapeDefaults.Padding)
	for i := 0; i < 100; i++ {
		wrapped := wrapDownlink(small)
		if len(wrapped) < minBytes {
			t.Fatalf("wrapped frame = %d bytes, want at least %d", len(wrapped), minBytes)
		}
		if len(wrapped) > minBytes+maxExtra+len(small) {
			t.Fatalf("wrapped frame = %d bytes, exceeds the profile bucket", len(wrapped))
		}
	}
}

func TestWSHeadersOmitCacheDirectives(t *testing.T) {
	tr := newTestTransport("wss://example.test", false)
	header := tr.handshakeHeader("wss://example.test/ws/stream")

	if got := header.Get("Cache-Control"); got != "" {
		t.Fatalf("Cache-Control = %q, want empty", got)
	}
	if got := header.Get("Pragma"); got != "" {
		t.Fatalf("Pragma = %q, want empty", got)
	}
	for _, want := range []string{"Sec-Fetch-Mode", "Origin", "User-Agent"} {
		if header.Get(want) == "" {
			t.Fatalf("%s is missing from the upgrade headers", want)
		}
	}
	if got := header.Get("Sec-Fetch-Mode"); got != "websocket" {
		t.Fatalf("Sec-Fetch-Mode = %q", got)
	}
}

func TestStreamURLHasNoQuery(t *testing.T) {
	got, err := buildStreamURL("wss://terminal.example.com", "room-1")
	if err != nil {
		t.Fatalf("buildStreamURL: %v", err)
	}
	if strings.Contains(got, "?") {
		t.Fatalf("stream URL carries a query string: %q", got)
	}
	if !strings.HasSuffix(got, "/ws/stream") {
		t.Fatalf("stream URL = %q", got)
	}
}
