package livekit

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"google.golang.org/protobuf/proto"
)

type capturedUpgrade struct {
	mu    sync.Mutex
	query string
	path  string
}

func (c *capturedUpgrade) record(r *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.query = r.URL.RawQuery
	c.path = r.URL.Path
}

func (c *capturedUpgrade) snapshot() (path, query string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.path, c.query
}

func signallingTestServer(t *testing.T, captured *capturedUpgrade) *httptest.Server {
	t.Helper()

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured.record(r)
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		join := &livekit.SignalResponse{
			Message: &livekit.SignalResponse_Join{
				Join: &livekit.JoinResponse{
					Room:        &livekit.Room{Name: "room-1", Sid: "RM_test"},
					Participant: &livekit.ParticipantInfo{Identity: "client", Sid: "PA_test"},
				},
			},
		}
		payload, err := proto.Marshal(join)
		if err != nil {
			return
		}
		if err := conn.WriteMessage(websocket.BinaryMessage, payload); err != nil {
			return
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func joinSignalURL(server *httptest.Server) string {
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

func TestSignalUpgradeUsesTheInstalledDialer(t *testing.T) {
	captured := &capturedUpgrade{}
	server := signallingTestServer(t, captured)

	session := newSignalSession("chrome", joinSignalURL(server))
	restore := installSignalDialer(session)
	defer restore()

	client := lksdk.NewRoom(nil)
	defer client.Disconnect()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	joinErr := make(chan error, 1)
	go func() {
		joinErr <- client.JoinWithContextAndToken(ctx, joinSignalURL(server), "test-token")
	}()

	deadline := time.After(10 * time.Second)
	for {
		path, query := captured.snapshot()
		if path != "" {
			if path != "/rtc" {
				t.Fatalf("signalling path = %q, want /rtc", path)
			}
			if !strings.Contains(query, "protocol=") || !strings.Contains(query, "auto_subscribe=") {
				t.Fatalf("query = %q, want the SDK's standard join parameters", query)
			}
			return
		}
		select {
		case <-deadline:
			t.Fatalf("no signalling upgrade was observed (err=%v)", <-joinErr)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestSignalUpgradePresentsTheUTLSProfile(t *testing.T) {
	helloCh := make(chan *tls.ClientHelloInfo, 1)

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.TLS = &tls.Config{
		GetConfigForClient: func(info *tls.ClientHelloInfo) (*tls.Config, error) {
			select {
			case helloCh <- info:
			default:
			}
			return nil, nil
		},
	}
	server.StartTLS()
	t.Cleanup(server.Close)

	session := newSignalSession("chrome", "wss://caller.example.com")
	dialer := dialerForSession(session)

	wsURL := "wss" + strings.TrimPrefix(server.URL, "https")

	_, _, _ = dialer.Dial(wsURL, http.Header{"Authorization": {"Bearer token"}})

	hello := waitForHello(t, helloCh)
	assertBrowserClientHello(t, hello)
}

func TestSignalDialerIsReleasedOnStop(t *testing.T) {
	before := websocket.DefaultDialer
	session := newSignalSession("safari", "wss://caller.example.com")

	restore := installSignalDialer(session)
	if websocket.DefaultDialer == before {
		t.Fatal("installing the signal dialer did not replace the shared dialer")
	}
	restore()
	if websocket.DefaultDialer != before {
		t.Fatal("the shared dialer was not restored on stop")
	}
}

func waitForHello(t *testing.T, helloCh <-chan *tls.ClientHelloInfo) *tls.ClientHelloInfo {
	t.Helper()
	select {
	case hello := <-helloCh:
		return hello
	case <-time.After(5 * time.Second):
		t.Fatal("the server never received a ClientHello")
		return nil
	}
}

func assertBrowserClientHello(t *testing.T, hello *tls.ClientHelloInfo) {
	t.Helper()
	isGrease := func(v uint16) bool { return v&0x0f0f == 0x0a0a }

	greaseSuites := 0
	for _, suite := range hello.CipherSuites {
		if isGrease(suite) {
			greaseSuites++
		}
	}
	if greaseSuites == 0 {
		t.Fatalf("ClientHello has no GREASE cipher suite, so it is not a browser: %v", hello.CipherSuites)
	}

	greaseVersions := 0
	tls13 := false
	for _, version := range hello.SupportedVersions {
		if isGrease(uint16(version)) {
			greaseVersions++
		}
		if version == tls.VersionTLS13 {
			tls13 = true
		}
	}
	if greaseVersions == 0 {
		t.Fatalf("ClientHello has no GREASE version, so it is not a browser: %v", hello.SupportedVersions)
	}
	if !tls13 {
		t.Fatalf("ClientHello versions = %v, want TLS 1.3 in the list", hello.SupportedVersions)
	}
	if len(hello.SupportedProtos) == 0 || hello.SupportedProtos[0] != "http/1.1" {
		t.Fatalf("ClientHello ALPN = %v, want http/1.1 for a WebSocket upgrade", hello.SupportedProtos)
	}
}
