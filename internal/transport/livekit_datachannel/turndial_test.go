package livekit_datachannel

import (
	"context"
	"net"
	"sync"
	"testing"

	"golang.org/x/net/proxy"

	"github.com/Esteviredzu/shampoore/internal/netdial"
	lk "github.com/Esteviredzu/shampoore/internal/provider/livekit"
)

type recordingDialer struct {
	mu    sync.Mutex
	calls []string
}

func (d *recordingDialer) Dial(network, addr string) (net.Conn, error) {
	d.mu.Lock()
	d.calls = append(d.calls, network+" "+addr)
	d.mu.Unlock()
	return nil, &net.AddrError{Err: "test dialer never connects", Addr: addr}
}

func (d *recordingDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return d.Dial(network, addr)
}

func (d *recordingDialer) last(t *testing.T) string {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.calls) == 0 {
		t.Fatal("dialer was never called")
	}
	return d.calls[len(d.calls)-1]
}

func (d *recordingDialer) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.calls)
}

func TestTURNDialerRewritesLiveKitPort443To5349(t *testing.T) {
	rec := &recordingDialer{}
	d := newTURNRewriteDialer("wss://lk.example.com", rec)

	_, _ = d.Dial("tcp", "lk.example.com:443")
	if got, want := rec.last(t), "tcp4 lk.example.com:5349"; got != want {
		t.Fatalf("dial = %q, want %q", got, want)
	}
}

func TestTURNDialerForcesTCP4(t *testing.T) {
	for _, network := range []string{"tcp", "tcp6", "tcp4"} {
		rec := &recordingDialer{}
		d := newTURNRewriteDialer("wss://lk.example.com", rec)

		_, _ = d.Dial(network, "lk.example.com:443")
		if got, want := rec.last(t), "tcp4 lk.example.com:5349"; got != want {
			t.Fatalf("network %q dialled %q, want %q", network, got, want)
		}
	}
}

func TestTURNDialerKeepsForeignHostPort(t *testing.T) {
	rec := &recordingDialer{}
	d := newTURNRewriteDialer("wss://lk.example.com", rec)

	_, _ = d.Dial("tcp", "turn.other.example:443")
	if got, want := rec.last(t), "tcp4 turn.other.example:443"; got != want {
		t.Fatalf("dial = %q, want the advertised foreign endpoint %q", got, want)
	}
}

func TestTURNDialerKeepsExplicitTURNPort(t *testing.T) {
	rec := &recordingDialer{}
	d := newTURNRewriteDialer("wss://lk.example.com", rec)

	_, _ = d.Dial("tcp", "lk.example.com:5349")
	if got, want := rec.last(t), "tcp4 lk.example.com:5349"; got != want {
		t.Fatalf("dial = %q, want %q", got, want)
	}

	_, _ = d.Dial("tcp", "lk.example.com:5350")
	if got, want := rec.last(t), "tcp4 lk.example.com:5350"; got != want {
		t.Fatalf("dial = %q, want %q", got, want)
	}
}

func TestSignalingHostParsing(t *testing.T) {
	cases := map[string]string{
		"wss://lk.example.com":        "lk.example.com",
		"wss://lk.example.com:7880":   "lk.example.com",
		"https://lk.example.com":      "lk.example.com",
		"lk.example.com":              "lk.example.com",
		"LK.Example.COM":              "lk.example.com",
		"  wss://lk.example.com/rtc ": "lk.example.com",
		"ws://127.0.0.1:7880":         "127.0.0.1",
		"":                            "",
	}
	for raw, want := range cases {
		if got := signalingHost(raw); got != want {
			t.Fatalf("signalingHost(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestTURNDialerContextAndPlainAgree(t *testing.T) {
	rec := &recordingDialer{}
	d := newTURNRewriteDialer("wss://lk.example.com", rec).(proxy.ContextDialer)

	_, _ = d.DialContext(context.Background(), "tcp6", "lk.example.com:443")
	viaContext := rec.last(t)

	rec2 := &recordingDialer{}
	d2 := newTURNRewriteDialer("wss://lk.example.com", rec2)
	_, _ = d2.Dial("tcp6", "lk.example.com:443")
	viaPlain := rec2.last(t)

	if viaContext != viaPlain {
		t.Fatalf("DialContext dialled %q but Dial dialled %q", viaContext, viaPlain)
	}
	if viaContext != "tcp4 lk.example.com:5349" {
		t.Fatalf("dial = %q", viaContext)
	}
}

func TestTURNDialerAcceptPlainBaseDialer(t *testing.T) {
	rec := &recordingDialer{}
	d := newTURNRewriteDialer("wss://lk.example.com", plainOnly{rec})

	if _, err := d.Dial("tcp", "lk.example.com:443"); err == nil {
		t.Fatal("expected the recording dialer to refuse the connection")
	}
	if got, want := rec.last(t), "tcp4 lk.example.com:5349"; got != want {
		t.Fatalf("dial = %q, want %q", got, want)
	}
}

type plainOnly struct{ inner *recordingDialer }

func (p plainOnly) Dial(network, addr string) (net.Conn, error) {
	return p.inner.Dial(network, addr)
}

func TestTURNRewriteDialerIsAProxyDialer(t *testing.T) {
	var d proxy.Dialer = newTURNRewriteDialer("wss://lk.example.com", nil)
	if d == nil {
		t.Fatal("newTURNRewriteDialer returned nil")
	}
	if _, ok := d.(proxy.ContextDialer); !ok {
		t.Fatal("dialer does not implement proxy.ContextDialer")
	}
}

func TestInstallTURNDialerWiresTheFactory(t *testing.T) {
	prev := lk.ICEDialerFactory()
	t.Cleanup(func() {
		lk.SetICEDialerFactory(prev)
	})

	installTURNDialer("wss://lk.example.com")

	d := lk.ICEDialerFactory()()
	if d == nil {
		t.Fatal("factory returned a nil dialer")
	}
	if _, ok := d.(*turnPortDialer); !ok {
		t.Fatalf("factory produced %T, want *turnPortDialer", d)
	}

	if got := d.(*turnPortDialer).host; got != "lk.example.com" {
		t.Fatalf("dialer host = %q, want the room host", got)
	}
}

func TestInstalledDialerUsesProtectedBase(t *testing.T) {
	prev := lk.ICEDialerFactory()
	t.Cleanup(func() {
		lk.SetICEDialerFactory(prev)
	})

	installTURNDialer("wss://lk.example.com")
	d, ok := lk.ICEDialerFactory()().(*turnPortDialer)
	if !ok {
		t.Fatalf("factory produced %T, want *turnPortDialer", lk.ICEDialerFactory()())
	}
	if _, ok := d.base.(netdial.ProtectedDialer); !ok {
		t.Fatalf("base dialer = %T, want netdial.ProtectedDialer", d.base)
	}
}
