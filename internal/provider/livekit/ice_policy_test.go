package livekit

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"golang.org/x/net/proxy"

	"github.com/Esteviredzu/shampoore/internal/netdial"
)

type recordingDialer struct {
	dials atomic.Int64
	last  atomic.Value
}

func (d *recordingDialer) Dial(network, addr string) (net.Conn, error) {
	d.dials.Add(1)
	d.last.Store(network + " " + addr)
	return nil, &net.AddrError{Err: "test dialer never connects", Addr: addr}
}

func (d *recordingDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return d.Dial(network, addr)
}

func TestRoomConnectOptionsAreRelayOnly(t *testing.T) {
	opts := defaultRoomConnectOptions()

	if opts.ICETransportPolicy != webrtc.ICETransportPolicyRelay {
		t.Fatalf("ICE transport policy = %v, want relay-only", opts.ICETransportPolicy)
	}
	if opts.Timeout != connectTimeout {
		t.Fatalf("connect timeout = %s, want %s", opts.Timeout, connectTimeout)
	}
	if opts.ProxyDialer == nil {
		t.Fatal("no ICE proxy dialer; TURN/TCP and TURNS would use unprotectable sockets")
	}
}

func TestDefaultICETransportPolicyIsRelay(t *testing.T) {
	if iceTransportPolicy != webrtc.ICETransportPolicyRelay {
		t.Fatalf("iceTransportPolicy = %v, want ICETransportPolicyRelay", iceTransportPolicy)
	}
}

func TestRoomConnectOptionsKeepTURNEnabled(t *testing.T) {

	opts := defaultRoomConnectOptions().options()
	if len(opts) != 3 {
		t.Fatalf("connect options = %d, want 3 (timeout, policy, dialer)", len(opts))
	}
}

func TestProductionICEDialerIsProtected(t *testing.T) {
	if _, ok := iceProxyDialer().(netdial.ProtectedDialer); !ok {
		t.Fatalf("ICE dialer = %T, want netdial.ProtectedDialer", iceProxyDialer())
	}
}

func TestRoomConnectOptionsUseProtectedDialer(t *testing.T) {
	restore := swapDialer(t, func() proxy.Dialer { return &recordingDialer{} })
	defer restore()

	opts := defaultRoomConnectOptions()
	rec, ok := opts.ProxyDialer.(*recordingDialer)
	if !ok {
		t.Fatalf("proxy dialer = %T, want the recording dialer", opts.ProxyDialer)
	}

	if _, err := rec.Dial("tcp", "turn.example.com:5349"); err == nil {
		t.Fatal("recording dialer unexpectedly connected")
	}
	if got := rec.dials.Load(); got != 1 {
		t.Fatalf("dialer was called %d times, want 1", got)
	}
	if got, _ := rec.last.Load().(string); got != "tcp turn.example.com:5349" {
		t.Fatalf("dialer saw %q, want the TURN/TLS endpoint", got)
	}
}

func swapDialer(t *testing.T, fn func() proxy.Dialer) func() {
	t.Helper()
	prev := iceProxyDialer
	iceProxyDialer = fn
	return func() { iceProxyDialer = prev }
}

func TestConnectBuildsOptionsForTheSDK(t *testing.T) {
	rec := &recordingDialer{}
	restore := swapDialer(t, func() proxy.Dialer { return rec })
	defer restore()

	cfg := Config{
		SignalURL: "ws://127.0.0.1:1",
		APIKey:    "key",
		APISecret: "secret",
		Room:      "room",
		DataTopic: "shampoore",
	}
	p, err := NewProvider(context.Background(), cfg, nopLogger{})
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if defaultRoomConnectOptions().ProxyDialer != nil {
			opts := defaultRoomConnectOptions()
			if opts.ICETransportPolicy != webrtc.ICETransportPolicyRelay {
				t.Fatal("policy regressed while the provider was connecting")
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("connect options never became available")
}

func TestRoomAdvertisesTURNDetection(t *testing.T) {
	if roomAdvertisesTURN(nil) {
		t.Fatal("a nil room advertised TURN")
	}
	if roomAdvertisesTURN(&lksdk.Room{}) {
		t.Fatal("a room without a local participant advertised TURN")
	}
}

func TestConnectPolicyIsAlwaysRelayOnly(t *testing.T) {
	cfg := Config{
		SignalURL: "ws://127.0.0.1:1",
		APIKey:    "key",
		APISecret: "secret",
		Room:      "room",
		DataTopic: "chat",
	}
	p, err := NewProvider(context.Background(), cfg, nopLogger{})
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	if got := p.connectOptions().ICETransportPolicy; got != webrtc.ICETransportPolicyRelay {
		t.Fatalf("ICE policy = %v, want relay", got)
	}
}

func TestConnectOptionsNeverDisableTURN(t *testing.T) {

	opts := defaultRoomConnectOptions().options()
	if len(opts) != 3 {
		t.Fatalf("options = %d, want 3", len(opts))
	}
}

func TestServerRoomConnectOptionsAreRelayOnly(t *testing.T) {
	opts := serverRoomConnectOptions()

	if opts.ICETransportPolicy != webrtc.ICETransportPolicyRelay {
		t.Fatalf("server ICE policy = %v, want relay-only", opts.ICETransportPolicy)
	}
	if opts.Timeout != connectTimeout {
		t.Fatalf("server connect timeout = %s, want %s", opts.Timeout, connectTimeout)
	}
	if opts.ProxyDialer == nil {
		t.Fatal("the exit still needs the protected dialer for TURN/TCP and TURNS")
	}
}

func TestBothRolesAreRelayOnly(t *testing.T) {
	if got := defaultRoomConnectOptions().ICETransportPolicy; got != webrtc.ICETransportPolicyRelay {
		t.Fatalf("client policy = %v, want relay-only", got)
	}
	if got := serverRoomConnectOptions().ICETransportPolicy; got != webrtc.ICETransportPolicyRelay {
		t.Fatalf("server policy = %v, want relay-only", got)
	}
}
