package stealth

import (
	"bufio"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

func readRequest(t *testing.T, conn net.Conn) (string, *http.Request) {
	t.Helper()
	reader := bufio.NewReader(conn)
	req, err := http.ReadRequest(reader)
	if err != nil {
		t.Fatalf("read request: %v", err)
	}
	return "", req
}

func TestBrowserConnInjectsBrowserHeaders(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	session := NewSession(SessionConfig{Profile: utlsdial.ProfileChrome})
	wrapped := NewBrowserConn(client, session)

	raw := "GET /rtc?version=2&protocol=17 HTTP/1.1\r\n" +
		"Host: caller.example.com\r\n" +
		"Authorization: Bearer tok\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"

	go func() {
		_, _ = wrapped.Write([]byte(raw))
	}()

	_, req := readRequest(t, server)

	if got := req.Header.Get("Authorization"); got != "Bearer tok" {
		t.Fatalf("Authorization = %q, want the caller token", got)
	}
	if got := req.Header.Get("User-Agent"); !strings.Contains(got, "Chrome") {
		t.Fatalf("User-Agent = %q, want a Chrome UA", got)
	}
	if got := req.Header.Get("Sec-Fetch-Mode"); got != "websocket" {
		t.Fatalf("Sec-Fetch-Mode = %q", got)
	}
	if got := req.Header.Get("Sec-Fetch-Dest"); got != "websocket" {
		t.Fatalf("Sec-Fetch-Dest = %q", got)
	}
	if got := req.Header.Get("Origin"); got != "https://caller.example.com" {
		t.Fatalf("Origin = %q, want the request host", got)
	}
	if got := req.Header.Get("Referer"); got != "https://caller.example.com/" {
		t.Fatalf("Referer = %q", got)
	}
	if got := req.Header.Get("Accept-Language"); got == "" {
		t.Fatal("Accept-Language is missing")
	}
}

func TestBrowserConnReplacesExistingBrowserHeaders(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	session := NewSession(SessionConfig{Profile: utlsdial.ProfileFirefox})
	wrapped := NewBrowserConn(client, session)

	raw := "GET /rtc HTTP/1.1\r\n" +
		"Host: caller.example.com\r\n" +
		"User-Agent: Go-http-client/1.1\r\n" +
		"Sec-Fetch-Mode: cors\r\n\r\n"

	go func() {
		_, _ = wrapped.Write([]byte(raw))
	}()

	buf := make([]byte, 4096)
	n, err := server.Read(buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	text := string(buf[:n])

	if strings.Count(strings.ToLower(text), "user-agent:") != 1 {
		t.Fatalf("User-Agent appears %d times:\n%s", strings.Count(strings.ToLower(text), "user-agent:"), text)
	}
	if strings.Contains(text, "Go-http-client") {
		t.Fatalf("the Go user agent survived:\n%s", text)
	}
	if !strings.Contains(text, "Firefox") {
		t.Fatalf("the Firefox profile did not reach the wire:\n%s", text)
	}
	if strings.Contains(text, "Sec-Fetch-Mode: cors") {
		t.Fatalf("the caller's Sec-Fetch-Mode survived:\n%s", text)
	}
	if !strings.Contains(text, "Sec-Fetch-Mode: websocket") {
		t.Fatalf("Sec-Fetch-Mode was not rewritten:\n%s", text)
	}
}

func TestBrowserConnPassesLaterWritesThrough(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	session := NewSession(SessionConfig{Profile: utlsdial.ProfileChrome})
	wrapped := NewBrowserConn(client, session)

	go func() {
		_, _ = wrapped.Write([]byte("GET /rtc HTTP/1.1\r\nHost: h\r\n\r\n"))
		_, _ = wrapped.Write([]byte{0x00, 0x01, 0x02, 0x03})
	}()

	if _, req := readRequest(t, server); req == nil {
		t.Fatal("no request")
	}

	payload := make([]byte, 4)
	if _, err := server.Read(payload); err != nil {
		t.Fatalf("read frame: %v", err)
	}
	if payload[0] != 0x00 || payload[3] != 0x03 {
		t.Fatalf("later bytes were rewritten: %v", payload)
	}
}

func TestBrowserConnLeavesNonUpgradeDataAlone(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	wrapped := NewBrowserConn(client, nil)
	payload := []byte("not-an-http-request")

	go func() {
		_, _ = wrapped.Write(payload)
	}()

	buf := make([]byte, len(payload))
	if _, err := server.Read(buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != string(payload) {
		t.Fatalf("data was rewritten: %q", buf)
	}
}

func TestBrowserConnHandlesANilConn(t *testing.T) {
	if got := NewBrowserConn(nil, nil); got != nil {
		t.Fatalf("NewBrowserConn(nil) = %v, want nil", got)
	}
}

func TestUpgradeHeadersSkipOriginWithoutHost(t *testing.T) {
	session := NewSession(SessionConfig{Profile: utlsdial.ProfileChrome})
	headers := session.UpgradeHeaders("")
	if len(headers["origin"]) != 0 {
		t.Fatalf("origin was invented without a host: %v", headers["origin"])
	}
	if len(headers["user-agent"]) == 0 {
		t.Fatal("no user agent without a host")
	}
}
