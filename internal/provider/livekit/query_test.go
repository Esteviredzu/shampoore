package livekit

import (
	"strings"
	"testing"

	"github.com/gorilla/websocket"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

func TestBrowserIdentityReportsAWebClient(t *testing.T) {
	info := browserIdentityFor(utlsdial.ProfileChrome)
	if info.SDK != "js" {
		t.Fatalf("SDK = %q, want js", info.SDK)
	}
	if info.Browser != "Chrome" || info.BrowserVersion == "" {
		t.Fatalf("browser = %q/%q", info.Browser, info.BrowserVersion)
	}
	if info.OS == "" {
		t.Fatal("OS is empty")
	}
}

func TestBrowserIdentityFollowsTheUTLSProfile(t *testing.T) {
	cases := map[utlsdial.Profile]string{
		utlsdial.ProfileChrome:  "Chrome",
		utlsdial.ProfileFirefox: "Firefox",
		utlsdial.ProfileSafari:  "Safari",
		utlsdial.ProfileIOS:     "Mobile Safari",
		utlsdial.ProfileEdge:    "Edge",
	}
	for profile, wantBrowser := range cases {
		info := browserIdentityFor(profile)
		if info.Browser != wantBrowser {
			t.Fatalf("profile %q browser = %q, want %q", profile, info.Browser, wantBrowser)
		}
		if info.SDK != "js" {
			t.Fatalf("profile %q SDK = %q", profile, info.SDK)
		}
	}
}

func TestResolveProfileFallsBackToChrome(t *testing.T) {
	cases := map[string]utlsdial.Profile{
		"":         utlsdial.ProfileChrome,
		"chrome":   utlsdial.ProfileChrome,
		"firefox":  utlsdial.ProfileFirefox,
		"random":   utlsdial.ProfileChrome,
		"nonsense": utlsdial.ProfileChrome,
	}
	for raw, want := range cases {
		if got := resolveProfile(raw); got != want {
			t.Fatalf("resolveProfile(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestSignalSessionDefaultsToChrome(t *testing.T) {
	session := newSignalSession("", "wss://caller.example.com")
	if session.profile != utlsdial.ProfileChrome {
		t.Fatalf("profile = %q, want chrome", session.profile)
	}
	if session.session == nil {
		t.Fatal("no stealth session was built")
	}
	if got := session.session.Meta().UserAgent; !strings.Contains(got, "Chrome") {
		t.Fatalf("User-Agent = %q, want a Chrome UA", got)
	}
}

func TestInstallSignalDialerTakesOverAndRestores(t *testing.T) {
	session := newSignalSession("firefox", "wss://caller.example.com")

	restore := installSignalDialer(session)
	if currentSignal.Load() != session {
		t.Fatal("the shared session slot was not published")
	}
	installed := websocket.DefaultDialer
	if installed == nil {
		t.Fatal("the shared dialer is nil")
	}
	if installed.NetDialTLSContext == nil {
		t.Fatal("the installed dialer has no uTLS dial function")
	}

	restore()
	if currentSignal.Load() != nil {
		t.Fatal("the shared session slot was not cleared")
	}
	if websocket.DefaultDialer == installed {
		t.Fatal("the previous dialer was not restored")
	}
}

func TestInstallSignalDialerWithNilSessionIsANoOp(t *testing.T) {
	restore := installSignalDialer(nil)
	restore()
	if currentSignal.Load() != nil {
		t.Fatal("a nil session published itself")
	}
}

func TestUpgradeHeadersCarryBrowserFetchMetadata(t *testing.T) {
	session := stealth.NewSession(stealth.SessionConfig{Profile: utlsdial.ProfileChrome})
	headers := session.UpgradeHeaders("caller.example.com")

	for _, key := range []string{"user-agent", "accept-language", "sec-fetch-mode", "sec-fetch-dest", "origin", "referer"} {
		if len(headers[key]) == 0 {
			t.Fatalf("upgrade headers have no %s: %v", key, headers)
		}
	}
	if got := headers["sec-fetch-mode"][0]; got != "websocket" {
		t.Fatalf("sec-fetch-mode = %q, want websocket", got)
	}
	if got := headers["origin"][0]; got != "https://caller.example.com" {
		t.Fatalf("origin = %q", got)
	}
}
