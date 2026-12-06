package stealth

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

func TestNewSessionMetadataMatchesFingerprint(t *testing.T) {
	for _, profile := range []utlsdial.Profile{utlsdial.ProfileChrome, utlsdial.ProfileEdge, utlsdial.ProfileIOS} {
		s := NewSession(SessionConfig{Profile: profile})
		fp, meta := s.Fingerprint(), s.Meta()
		if meta.UserAgent != fp.UA {
			t.Fatalf("profile %s UA %q != fingerprint UA %q", profile, meta.UserAgent, fp.UA)
		}
		if meta.Screen.Width <= 0 || meta.Screen.Height <= 0 || meta.HWConcurrency <= 0 {
			t.Fatalf("profile %s has invalid metadata: %+v", profile, meta)
		}
		if profile != utlsdial.ProfileIOS && meta.Screen != (Screen{Width: 1920, Height: 1080}) {
			t.Fatalf("desktop profile %s screen = %+v", profile, meta.Screen)
		}
		if profile == utlsdial.ProfileChrome || profile == utlsdial.ProfileEdge {
			if meta.SecCHUA == "" || !strings.Contains(meta.SecCHUA, major(fp.Hello.Version)) {
				t.Fatalf("profile %s has inconsistent client hints: %+v", profile, meta)
			}
		}
		if profile == utlsdial.ProfileIOS && meta.SecCHUAMobile != "?1" {
			t.Fatalf("iOS mobile hint = %q", meta.SecCHUAMobile)
		}
	}
}

func TestApplyHeadersAndSDKTransport(t *testing.T) {
	s := NewSession(SessionConfig{Profile: utlsdial.ProfileChrome})
	req := httptest.NewRequest(http.MethodGet, "https://example.test/", nil)
	if err := s.ApplyHeaders(req, NavDocument); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"User-Agent":       s.Meta().UserAgent,
		"Sec-CH-UA":        s.Meta().SecCHUA,
		"Sec-CH-UA-Mobile": "?0",
		"Sec-Fetch-Mode":   "navigate",
		"Accept-Encoding":  "gzip, deflate, br, zstd",
	} {
		if got := req.Header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}

	var gotUA, gotSDK string
	base := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		gotUA = r.Header.Get("User-Agent")
		gotSDK = r.Header.Get("X-SDK-Version")
		return &http.Response{StatusCode: http.StatusNoContent, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
	})
	wrapped := s.SDKTransport(base, SDKTransportOptions{
		SuppressUserAgentSubstrings: []string{"minio-go"},
	})
	sdkReq := httptest.NewRequest(http.MethodGet, "https://example.test/api", nil)
	sdkReq.Header.Set("User-Agent", "MinIO (linux; amd64) minio-go/test")
	sdkReq.Header.Set("X-SDK-Version", "test")
	if _, err := wrapped.RoundTrip(sdkReq); err != nil {
		t.Fatal(err)
	}
	if gotUA != s.Meta().UserAgent || gotSDK != "" {
		t.Fatalf("SDK headers not normalized: UA=%q SDK=%q", gotUA, gotSDK)
	}

	var gotEncoding string
	compressedBase := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		gotEncoding = r.Header.Get("Accept-Encoding")
		return &http.Response{StatusCode: http.StatusNoContent, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
	})
	identity := s.SDKTransport(compressedBase, SDKTransportOptions{DisableCompression: true})
	identityReq := httptest.NewRequest(http.MethodGet, "https://example.test/api", nil)
	identityReq.Header.Set("Accept-Encoding", "gzip, br")
	if _, err := identity.RoundTrip(identityReq); err != nil {
		t.Fatal(err)
	}
	if gotEncoding != "identity" {
		t.Fatalf("DisableCompression Accept-Encoding = %q, want identity", gotEncoding)
	}
}

func TestHTTP1TransportAndWSDialerAreConfigured(t *testing.T) {
	s := NewSession(SessionConfig{Profile: utlsdial.ProfileFirefox})
	transport, ok := s.HTTPTransport(HTTPTransportOptions{HTTP1Only: true}).(*browserHeadersTransport)
	if !ok {
		t.Fatalf("HTTPTransport type = %T", s.HTTPTransport(HTTPTransportOptions{HTTP1Only: true}))
	}
	base, ok := transport.base.(*http.Transport)
	if !ok || !base.DisableKeepAlives || base.Proxy != nil {
		t.Fatalf("unexpected ordered HTTP/1 transport: %#v", transport.base)
	}
	dialer := s.WSDialer(WSOptions{Subprotocols: []string{"app.v1"}})
	if dialer.NetDialTLSContext == nil || dialer.Subprotocols[0] != "app.v1" {
		t.Fatalf("unexpected websocket dialer: %+v", dialer)
	}
	_ = context.Background()
	_ = io.Discard
}
