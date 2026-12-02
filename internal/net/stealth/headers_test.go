package stealth

import (
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

func TestWSHeadersAndRedirectRecomputeFetchMetadata(t *testing.T) {
	s := NewSession(SessionConfig{Profile: utlsdial.ProfileChrome})
	h := s.WSHeaders("wss://media.example.test/ws", nil)
	if h.Get("Origin") != "https://media.example.test" || h.Get("Sec-Fetch-Mode") != "websocket" {
		t.Fatalf("unexpected WS headers: %#v", h)
	}
	previousURL, _ := url.Parse("https://a.example.test/start")
	nextURL, _ := url.Parse("https://b.example.test/next")
	previous := &http.Request{URL: previousURL, Header: make(http.Header), Method: http.MethodGet}
	next := &http.Request{URL: nextURL, Header: make(http.Header), Method: http.MethodGet}
	if err := s.CheckRedirect(next, []*http.Request{previous}); err != nil {
		t.Fatal(err)
	}
	if got := next.Header.Get("Sec-Fetch-Site"); got != "same-site" {
		t.Fatalf("same-site fetch metadata = %q", got)
	}
	if got := next.Header.Get("Referer"); got != previousURL.String() {
		t.Fatalf("referer = %q", got)
	}
	if next.Header.Get("Origin") != "https://a.example.test" {
		t.Fatalf("same-site redirect origin = %q", next.Header.Get("Origin"))
	}

	otherURL, _ := url.Parse("https://elsewhere.invalid/")
	other := &http.Request{URL: otherURL, Header: make(http.Header), Method: http.MethodGet}
	if err := s.CheckRedirect(other, []*http.Request{previous}); err != nil {
		t.Fatal(err)
	}
	if got := other.Header.Get("Sec-Fetch-Site"); got != "cross-site" {
		t.Fatalf("cross-site fetch metadata = %q", got)
	}
	if other.Header.Get("Origin") != "" {
		t.Fatalf("cross-site Origin should be removed, got %q", other.Header.Get("Origin"))
	}
}

func TestOrderedHandshakeHeaders(t *testing.T) {
	block := []byte("GET / HTTP/1.1\r\nHost: example.test\r\nUser-Agent: ua\r\nSec-WebSocket-Key: key\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
	got, err := reorderHeaderBlock(block)
	if err != nil {
		t.Fatal(err)
	}
	text := string(got)
	if !strings.HasPrefix(text, "GET / HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade\r\nUser-Agent: ua\r\n") {
		t.Fatalf("headers were not reordered: %q", text)
	}
	if !strings.HasSuffix(text, "\r\n\r\n") {
		t.Fatalf("header terminator missing: %q", text)
	}
}
