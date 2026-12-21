package httpstream

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func shapedProfile() MimicProfile {
	profile := mediaProfile()
	profile.WireMagic = "JFN1"
	profile.MaxMediaRateBps = 0
	return profile.Normalize()
}

func TestWireMagicReplacesTheFrameLiteral(t *testing.T) {
	profile := shapedProfile()
	if got := profile.frameMagicBytes(); got != [4]byte{'J', 'F', 'N', '1'} {
		t.Fatalf("frame magic = %v", got)
	}
	frame := encodeFrameMagic(profile.frameMagicBytes(), frameData, [16]byte{}, 1, 1, 0, [][]byte{[]byte("payload")}, 0)
	if !bytes.HasPrefix(frame, []byte("JFN1")) {
		t.Fatalf("frame does not start with the shaped magic: % x", frame[:4])
	}
	if bytes.Contains(frame, []byte("HST1")) {
		t.Fatal("the default magic leaked onto the wire")
	}
	if _, err := decodeFrameMagic(profile.frameMagicBytes(), frame, 1<<20); err != nil {
		t.Fatalf("decode shaped frame: %v", err)
	}
	if _, err := decodeFrame(frame, 1<<20); err == nil {
		t.Fatal("a frame with shaped magic must not decode as the default format")
	}
}

func TestWireMagicRoundTripsThroughUplinkBody(t *testing.T) {
	profile := shapedProfile()
	frame := encodeFrameMagic(profile.frameMagicBytes(), frameData, [16]byte{}, 1, 7, 0, [][]byte{[]byte("payload")}, 0)
	_, body, err := profile.UplinkSpecs[0].WrapUplinkBody(frame)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	raw, err := profile.UnwrapUplinkBody(profile.UplinkSpecs[0].ContentType, body)
	if err != nil {
		t.Fatalf("unwrap: %v", err)
	}
	if !bytes.Equal(raw, frame) {
		t.Fatal("uplink round trip changed the frame")
	}
}

func TestShapedProfileEndToEnd(t *testing.T) {
	profile := shapedProfile()
	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	srv, httpClient, _, _ := newH2Server(t, handler)
	cfg := ClientConfig{
		BaseURL:         srv.URL,
		Secret:          testSecret,
		Namespace:       testNamespace,
		UserID:          "alice",
		ExitNodeID:      "42",
		HTTPClient:      httpClient,
		Logger:          testLogger{},
		MaxMessageSize:  8 << 10,
		AckInterval:     20 * time.Millisecond,
		ReadIdleTimeout: 3 * time.Second,
		ReconnectDelay:  10 * time.Millisecond,
		ReconnectMax:    50 * time.Millisecond,
	}
	client, err := NewClient(profile, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	payload := []byte("shaped-echo")
	if err := client.Send(ctx, payload); err != nil {
		t.Fatalf("send: %v", err)
	}
	got, err := client.Receive(ctx)
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo mismatch: %q", got)
	}
}

func TestMediaThrottleLimitsRate(t *testing.T) {
	throttle := newMediaThrottle(1 << 20)
	if throttle == nil {
		t.Fatal("throttle was not created")
	}
	var total time.Duration
	for i := 0; i < 8; i++ {
		total += throttle.delay(1 << 19)
	}
	if total <= 0 {
		t.Fatal("throttle never delayed a burst above the ceiling")
	}
	if throttle := newMediaThrottle(0); throttle != nil {
		t.Fatal("a zero rate cap must disable the throttle")
	}
}

func TestNoContentAckKeepsTheProtocolHeader(t *testing.T) {
	profile := shapedProfile()
	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	srv := httptest.NewTLSServer(handler)
	defer srv.Close()

	sessionID := strings.Repeat("cd", 16)
	info := SessionInfo{SessionID: sessionID, Namespace: testNamespace, UserID: "alice", ExitNodeID: "42", Role: RoleClient}
	token, err := signSessionToken(testSecret, info, time.Now(), time.Minute)
	if err != nil {
		t.Fatalf("token: %v", err)
	}
	sid, err := parseSessionID(sessionID)
	if err != nil {
		t.Fatalf("session id: %v", err)
	}
	frame := encodeFrameMagic(profile.frameMagicBytes(), frameData, sid, 1, 3, 0, [][]byte{[]byte("x")}, 0)
	contentType, body, err := profile.UplinkSpecs[0].WrapUplinkBody(frame)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/Sessions/Playing", strings.NewReader(string(body)))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", contentType)
	if err := profile.applySessionToken(req, token); err != nil {
		t.Fatalf("apply token: %v", err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	if got := resp.Header.Get(profile.AckHeader); got != "3" {
		t.Fatalf("ack header = %q, want 3", got)
	}
}
