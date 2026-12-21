package httpstream

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

type browserRecorder struct {
	next http.Handler

	mu   sync.Mutex
	seen []*http.Request
}

func (r *browserRecorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.seen = append(r.seen, req.Clone(context.Background()))
	r.mu.Unlock()
	r.next.ServeHTTP(w, req)
}

func (r *browserRecorder) snapshot() []*http.Request {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*http.Request, len(r.seen))
	copy(out, r.seen)
	return out
}

func browserProfile() MimicProfile {
	profile := mediaProfile()
	profile.ForceHeaders = map[string]string{"Server": "Kestrel"}
	profile.UplinkResponse = UplinkResponse{Status: http.StatusNoContent}
	return profile.Normalize()
}

func TestClientSendsBrowserHeaders(t *testing.T) {
	profile := browserProfile()
	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	recorder := &browserRecorder{next: handler}
	srv, httpClient, _, _ := newH2Server(t, recorder)

	session := stealth.NewSession(stealth.SessionConfig{
		Profile: utlsdial.ProfileFirefox,
	})
	cfg := ClientConfig{
		BaseURL:         srv.URL,
		Secret:          testSecret,
		Namespace:       testNamespace,
		UserID:          "alice",
		ExitNodeID:      "42",
		HTTPClient:      httpClient,
		Logger:          testLogger{},
		Stealth:         session,
		MaxMessageSize:  32 << 10,
		AckInterval:     20 * time.Millisecond,
		ReadIdleTimeout: 5 * time.Second,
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

	go func() {
		for i := 0; i < 3; i++ {
			if err := client.Send(ctx, []byte("progress")); err != nil {
				return
			}
		}
	}()
	waitUntil(t, 8*time.Second, "a shaped request", func() bool {
		return len(recorder.snapshot()) >= 2
	})

	wantLanguage := session.AcceptLanguage()
	for _, req := range recorder.snapshot() {
		if got := req.Header.Get("Accept-Language"); got != wantLanguage {
			t.Fatalf("%s %s: Accept-Language = %q, want %q", req.Method, req.URL.Path, got, wantLanguage)
		}
		if got := req.Header.Get("Sec-Fetch-Site"); got == "" {
			t.Fatalf("%s %s: missing Sec-Fetch-Site", req.Method, req.URL.Path)
		}
		if got := req.Header.Get("Sec-Fetch-Mode"); got != "cors" {
			t.Fatalf("%s %s: Sec-Fetch-Mode = %q", req.Method, req.URL.Path, got)
		}
		if got := req.Header.Get("Sec-Fetch-Dest"); got != "empty" {
			t.Fatalf("%s %s: Sec-Fetch-Dest = %q", req.Method, req.URL.Path, got)
		}
		if !strings.Contains(req.Header.Get("User-Agent"), "Firefox") {
			t.Fatalf("%s %s: User-Agent = %q", req.Method, req.URL.Path, req.Header.Get("User-Agent"))
		}
		if req.Header.Get("Accept-Encoding") == "" {
			t.Fatalf("%s %s: missing Accept-Encoding", req.Method, req.URL.Path)
		}
	}
}

func TestExitStampsKestrelBanner(t *testing.T) {
	profile := browserProfile()
	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	recorder := &browserRecorder{next: handler}
	srv, httpClient, _, _ := newH2Server(t, recorder)

	sessionID, _, err := newSessionID()
	if err != nil {
		t.Fatalf("session id: %v", err)
	}
	cfg := ClientConfig{
		BaseURL:         srv.URL,
		Secret:          testSecret,
		Namespace:       testNamespace,
		SessionID:       sessionID,
		UserID:          "alice",
		ExitNodeID:      "42",
		HTTPClient:      httpClient,
		Logger:          testLogger{},
		MaxMessageSize:  32 << 10,
		AckInterval:     20 * time.Millisecond,
		ReadIdleTimeout: 5 * time.Second,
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

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/Videos/x/stream.mp4", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	token, err := signSessionToken(testSecret, SessionInfo{
		SessionID: sessionID, Namespace: testNamespace, UserID: "alice", ExitNodeID: "42", Role: RoleClient,
	}, time.Now(), time.Minute)
	if err != nil {
		t.Fatalf("token: %v", err)
	}
	if err := profile.applySessionToken(req, token); err != nil {
		t.Fatalf("apply token: %v", err)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("status = %d (headers: %v)", resp.StatusCode, resp.Header)
	}
	if got := resp.Header.Get("Server"); got != "Kestrel" {
		t.Fatalf("Server = %q, want Kestrel (headers: %v)", got, resp.Header)
	}
}

func TestExitUplinkReturnsNoContent(t *testing.T) {
	profile := browserProfile()
	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	srv := httptest.NewTLSServer(handler)
	defer srv.Close()

	sessionID := strings.Repeat("ab", 16)
	info := SessionInfo{SessionID: sessionID, Namespace: testNamespace, UserID: "alice", ExitNodeID: "42", Role: RoleClient}
	token, err := signSessionToken(testSecret, info, time.Now(), time.Minute)
	if err != nil {
		t.Fatalf("token: %v", err)
	}
	sid, err := parseSessionID(sessionID)
	if err != nil {
		t.Fatalf("session id: %v", err)
	}
	frame := encodeFrame(frameKeepAlive, sid, 1, 0, 0, nil, 0)
	contentType, body, err := profile.UplinkSpecs[0].WrapUplinkBody(frame)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/Sessions/Playing/Progress", strings.NewReader(string(body)))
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
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", resp.StatusCode)
	}
	if got := resp.Header.Get("Server"); got != "Kestrel" {
		t.Fatalf("Server = %q, want Kestrel", got)
	}
	if got := resp.Header.Get("X-Request-Id"); got == "" {
		t.Fatal("204 response lost the protocol ack header")
	}
}
