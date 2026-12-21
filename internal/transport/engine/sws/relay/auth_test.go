package relay

import (
	"bytes"
	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func fixedNow() time.Time {
	return time.Unix(1_760_000_000, 0).UTC()
}

func TestBuildAndVerifyAuthToken(t *testing.T) {
	now := fixedNow()
	token := swsengine.BuildAuthToken("room-1", "secret", now)
	parts := strings.Split(token, ".")
	if len(parts) != 4 {
		t.Fatalf("token = %q", token)
	}
	if parts[0] != swsengine.AuthTokenVersion {
		t.Fatalf("version = %q", parts[0])
	}
	if parts[1] != "29333333" {
		t.Fatalf("minute = %q", parts[1])
	}
	if !swsengine.VerifyAuthToken("room-1", "secret", token, now) {
		t.Fatal("fresh token rejected")
	}

	if !swsengine.VerifyAuthToken("room-1", "secret", token, now.Add(2*time.Minute)) {
		t.Fatal("token rejected inside the +2m window")
	}
	if !swsengine.VerifyAuthToken("room-1", "secret", token, now.Add(-2*time.Minute)) {
		t.Fatal("token rejected inside the -2m window")
	}
	if swsengine.VerifyAuthToken("room-1", "secret", token, now.Add(3*time.Minute)) {
		t.Fatal("stale token accepted")
	}
	if swsengine.VerifyAuthToken("room-1", "secret", token, now.Add(-3*time.Minute)) {
		t.Fatal("future token accepted")
	}

	for name, mutate := range map[string]func() bool{
		"other room":     func() bool { return swsengine.VerifyAuthToken("room-2", "secret", token, now) },
		"other password": func() bool { return swsengine.VerifyAuthToken("room-1", "nope", token, now) },
		"empty password": func() bool { return swsengine.VerifyAuthToken("room-1", "", token, now) },
		"empty room":     func() bool { return swsengine.VerifyAuthToken("", "secret", token, now) },
		"missing token":  func() bool { return swsengine.VerifyAuthToken("room-1", "secret", "", now) },
		"bad format":     func() bool { return swsengine.VerifyAuthToken("room-1", "secret", "v1.abc", now) },
		"bad version":    func() bool { return swsengine.VerifyAuthToken("room-1", "secret", "v2"+token[2:], now) },
		"bad nonce":      func() bool { return swsengine.VerifyAuthToken("room-1", "secret", "v1.29333333.zz.aa", now) },
		"tampered mac": func() bool {
			repl := "0"
			if strings.HasSuffix(token, "0") {
				repl = "1"
			}
			return swsengine.VerifyAuthToken("room-1", "secret", token[:len(token)-1]+repl, now)
		},
	} {
		if mutate() {
			t.Fatalf("%s was accepted", name)
		}
	}
}

func TestAuthProtocolsCarryOnlyTelemetry(t *testing.T) {
	now := fixedNow()
	for _, password := range []string{"secret", ""} {
		protocols := swsengine.AuthProtocols("room-1", password, now)
		if len(protocols) != 1 || protocols[0] != swsengine.SubprotocolTelemetry {
			t.Fatalf("protocols (password=%q) = %v", password, protocols)
		}
	}
}

func TestLegacyAuthProtocolsStillVerify(t *testing.T) {
	now := fixedNow()
	protocols := swsengine.LegacyAuthProtocols("room-1", "secret", now)
	if len(protocols) != 2 || protocols[0] != swsengine.SubprotocolTelemetry {
		t.Fatalf("protocols = %v", protocols)
	}
	if !swsengine.VerifyAuthToken("room-1", "secret", protocols[1], now) {
		t.Fatal("legacy token does not verify")
	}
}

func TestHelloRoundTrip(t *testing.T) {
	now := fixedNow()
	raw, err := swsengine.EncodeHello("room-1", "secret", now)
	if err != nil {
		t.Fatalf("encode hello: %v", err)
	}
	hello, ok := swsengine.ParseHello(raw)
	if !ok {
		t.Fatalf("hello was not recognised: %q", raw)
	}
	if hello.Room != "room-1" {
		t.Fatalf("room = %q", hello.Room)
	}
	if !swsengine.VerifyAuthToken(hello.Room, "secret", hello.Token, now) {
		t.Fatal("hello token does not verify")
	}
}

func TestParseHelloRejectsNonHelloPayloads(t *testing.T) {
	cases := map[string][]byte{
		"empty":        nil,
		"random bytes": bytes.Repeat([]byte{0x5a}, 64),
		"plain json":   []byte(`{"price":1}`),
		"tick":         []byte(`{"type":"tick","ts":1}`),
		"no room":      []byte(`{"type":"hello","token":"v1.1.aa.bb"}`),
		"slash room":   []byte(`{"type":"hello","room":"a/b","token":"v1.1.aa.bb"}`),
		"too long":     append([]byte(`{"type":"hello","room":"`), append(bytes.Repeat([]byte("r"), swsengine.MaxHelloBytes), []byte(`"}`)...)...),
	}
	for name, raw := range cases {
		if _, ok := swsengine.ParseHello(raw); ok {
			t.Fatalf("%s was accepted as a hello", name)
		}
	}
}

func TestAuthTokenFromRequest(t *testing.T) {
	now := fixedNow()
	token := swsengine.BuildAuthToken("room-1", "secret", now)
	r := httptest.NewRequest(http.MethodGet, "/ws/stream?room=room-1", nil)
	r.Header.Set("Sec-WebSocket-Protocol", swsengine.SubprotocolTelemetry+", "+token)
	if got := swsengine.AuthTokenFromRequest(r); got != token {
		t.Fatalf("token = %q, want %q", got, token)
	}
	if got := swsengine.WSProtocols(r); len(got) != 2 {
		t.Fatalf("protocols = %v", got)
	}

	empty := httptest.NewRequest(http.MethodGet, "/ws/stream", nil)
	if got := swsengine.AuthTokenFromRequest(empty); got != "" {
		t.Fatalf("unexpected token %q", got)
	}
}

func TestAuthorizedSupportsLegacyHeaderAndHMAC(t *testing.T) {
	now := fixedNow()
	s := New("secret")
	s.now = func() time.Time { return now }

	legacy := httptest.NewRequest(http.MethodGet, "/ws/room-1", nil)
	legacy.Header.Set("X-Room-Password", "secret")
	if !s.authorized(legacy, "room-1") {
		t.Fatal("legacy password rejected")
	}
	query := httptest.NewRequest(http.MethodGet, "/ws/room-1?password=secret", nil)
	if s.authorized(query, "room-1") {
		t.Fatal("password in the query string must not be accepted")
	}

	token := httptest.NewRequest(http.MethodGet, "/ws/stream", nil)
	token.Header.Set("Sec-WebSocket-Protocol", swsengine.SubprotocolTelemetry+", "+swsengine.BuildAuthToken("room-1", "secret", now))
	if !s.authorized(token, "room-1") {
		t.Fatal("legacy HMAC subprotocol rejected")
	}

	hello, err := swsengine.EncodeHello("room-1", "secret", now)
	if err != nil {
		t.Fatalf("encode hello: %v", err)
	}
	decoded, ok := swsengine.ParseHello(hello)
	if !ok || !s.authorizeHello(httptest.NewRequest(http.MethodGet, "/ws/stream", nil), decoded) {
		t.Fatal("hello HMAC rejected")
	}

	wrong := httptest.NewRequest(http.MethodGet, "/ws/stream", nil)
	wrong.Header.Set("Sec-WebSocket-Protocol", swsengine.SubprotocolTelemetry)
	if s.authorized(wrong, "room-1") {
		t.Fatal("request without token was authorized")
	}

	open := New("")
	if !open.authorized(wrong, "anything") {
		t.Fatal("passwordless relay rejected a room join")
	}
}
