package muxproxy

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
)

func ruleFilter(t *testing.T, text string) *geofilter.Filter {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "p.rules"), []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rules.state.json"), []byte(`{"p": true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	f := geofilter.NewFilter(geofilter.ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatalf("load rules: %v", err)
	}
	return f
}

func pipePair() (net.Conn, net.Conn) { return net.Pipe() }

func TestLazySniffBufersUntilMessageComplete(t *testing.T) {
	opened := make(chan string, 1)
	directCalls := make(chan struct{}, 1)
	c := newTestSniffConn(t, func(prefix []byte) (string, sniffDecision) {
		if bytes.Contains(prefix, []byte("blocked.example")) {
			return "blocked.example", sniffBlock
		}
		return "allowed.example", sniffTunnel
	}, func(host string) (net.Conn, error) {
		opened <- host
		return newBufferedTestConn(), nil
	})
	c.direct = func() (net.Conn, error) {
		directCalls <- struct{}{}
		return newBufferedTestConn(), nil
	}

	go func() {
		buf := make([]byte, 64)
		_, _ = c.Read(buf)
	}()

	hello := testClientHello(t, "allowed.example")
	if _, err := c.Write(hello[:len(hello)/2]); err != nil {
		t.Fatalf("partial write: %v", err)
	}
	select {
	case <-opened:
		t.Fatal("connection opened before the message was complete")
	case <-time.After(100 * time.Millisecond):
	}

	if _, err := c.Write(hello[len(hello)/2:]); err != nil {
		t.Fatalf("second write: %v", err)
	}
	select {
	case host := <-opened:
		if host != "allowed.example" {
			t.Fatalf("opened for %q", host)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("connection was never opened")
	}
	select {
	case <-directCalls:
		t.Fatal("a tunnel verdict must not dial directly")
	default:
	}
}

func TestLazySniffReadWaitsForPartialPrefix(t *testing.T) {

	server, peer := net.Pipe()
	defer server.Close()
	defer peer.Close()

	go func() { _, _ = io.Copy(io.Discard, peer) }()

	c := newTestSniffConn(t, func(prefix []byte) (string, sniffDecision) {
		return "split.example", sniffTunnel
	}, func(host string) (net.Conn, error) {
		return server, nil
	})

	hello := testClientHello(t, "split.example")
	if len(hello) < 8 {
		t.Fatalf("client hello too short: %d", len(hello))
	}
	half := len(hello) / 2

	type readResult struct {
		data string
		err  error
	}
	reads := make(chan readResult, 1)
	go func() {
		buf := make([]byte, 64)
		n, err := c.Read(buf)
		reads <- readResult{data: string(buf[:n]), err: err}
	}()

	if _, err := c.Write(hello[:half]); err != nil {
		t.Fatalf("first write: %v", err)
	}
	select {
	case got := <-reads:
		if errors.Is(got.err, io.EOF) {
			t.Fatal("Read returned io.EOF on a partial prefix; the reader half is lost")
		}
		t.Fatalf("Read returned early: %q, %v", got.data, got.err)
	case <-time.After(80 * time.Millisecond):

	}

	if _, err := c.Write(hello[half:]); err != nil {
		t.Fatalf("second write: %v", err)
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		_, _ = peer.Write([]byte("greeting"))
	}()
	select {
	case got := <-reads:
		if got.err != nil {
			t.Fatalf("Read after completion = %v", got.err)
		}
		if got.data != "greeting" {
			t.Fatalf("Read = %q, want the server greeting", got.data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Read never returned after the message was completed")
	}
}

func TestLazySniffBlocksAfterNameIsKnown(t *testing.T) {
	c := newTestSniffConn(t, func(prefix []byte) (string, sniffDecision) {
		return "blocked.example", sniffBlock
	}, func(host string) (net.Conn, error) {
		t.Fatal("blocked name opened a connection")
		return nil, nil
	})

	hello := testClientHello(t, "blocked.example")
	if _, err := c.Write(hello); !errors.Is(err, errSniffBlocked) {
		t.Fatalf("err = %v, want errSniffBlocked", err)
	}
}

func TestLazySniffReplaysPrefix(t *testing.T) {
	var received bytes.Buffer
	sink := newRecordingConn(&received)
	c := newTestSniffConn(t, func(prefix []byte) (string, sniffDecision) {
		return "allowed.example", sniffTunnel
	}, func(host string) (net.Conn, error) {
		return sink, nil
	})

	payload := []byte("GET / HTTP/1.1\r\nHost: allowed.example\r\n\r\n")
	if _, err := c.Write(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := received.String(); got != string(payload) {
		t.Fatalf("replayed %q, want %q", got, payload)
	}
}

func TestLazySniffRoutesUnknownNameToTunnel(t *testing.T) {
	direct := make(chan struct{}, 1)
	opened := make(chan struct{}, 1)
	c := newTestSniffConn(t, func(prefix []byte) (string, sniffDecision) {
		return "", sniffTunnel
	}, func(host string) (net.Conn, error) {
		select {
		case opened <- struct{}{}:
		default:
		}
		return newBufferedTestConn(), nil
	})
	c.direct = func() (net.Conn, error) {
		direct <- struct{}{}
		return newBufferedTestConn(), nil
	}

	if _, err := c.Write([]byte{0x00, 0x01, 0x02}); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case <-opened:
	case <-time.After(2 * time.Second):
		t.Fatal("unknown destination did not open a tunnel connection")
	}
	select {
	case <-direct:
		t.Fatal("unknown destination leaked through the direct path")
	default:
	}
}

func TestLazySniffBypassRuleUsesDirect(t *testing.T) {
	direct := make(chan struct{}, 1)
	c := newTestSniffConn(t, func(prefix []byte) (string, sniffDecision) {
		return "local.example", sniffDirect
	}, func(host string) (net.Conn, error) {
		t.Fatal("bypass verdict must not use the tunnel")
		return nil, nil
	})
	c.direct = func() (net.Conn, error) {
		direct <- struct{}{}
		return newBufferedTestConn(), nil
	}

	if _, err := c.Write([]byte("GET / HTTP/1.1\r\nHost: local.example\r\n\r\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case <-direct:
	case <-time.After(2 * time.Second):
		t.Fatal("bypass rule did not dial directly")
	}
}

func TestLazySniffDirectFailureFallsBackToTunnel(t *testing.T) {
	opened := make(chan struct{}, 1)
	c := newTestSniffConn(t, func(prefix []byte) (string, sniffDecision) {
		return "local.example", sniffDirect
	}, func(host string) (net.Conn, error) {
		select {
		case opened <- struct{}{}:
		default:
		}
		return newBufferedTestConn(), nil
	})
	c.direct = func() (net.Conn, error) {
		return nil, errors.New("direct dial failed")
	}

	if _, err := c.Write([]byte("GET / HTTP/1.1\r\nHost: local.example\r\n\r\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case <-opened:
	case <-time.After(2 * time.Second):
		t.Fatal("a failed direct dial did not fall back to the tunnel")
	}
}

func TestLazySniffReadAfterSilence(t *testing.T) {
	opened := make(chan struct{}, 1)

	server, peer := pipePair()
	defer server.Close()
	defer peer.Close()

	go func() {

		if _, err := peer.Write([]byte("server-greeting")); err != nil {
			return
		}
		buf := make([]byte, 32)
		_, _ = peer.Read(buf)
	}()

	c := newTestSniffConn(t, func(prefix []byte) (string, sniffDecision) {
		return "", sniffTunnel
	}, func(host string) (net.Conn, error) {
		select {
		case opened <- struct{}{}:
		default:
		}
		return server, nil
	})
	c.timeout = 100 * time.Millisecond
	c.direct = func() (net.Conn, error) {
		t.Fatal("a silent client must not be dialed directly")
		return nil, nil
	}

	buf := make([]byte, 32)
	n, err := c.Read(buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf[:n]) != "server-greeting" {
		t.Fatalf("read %q", buf[:n])
	}
	select {
	case <-opened:
	default:
		t.Fatal("silent client never opened a connection")
	}
}

func TestLazySniffCloseIsIdempotent(t *testing.T) {
	c := newTestSniffConn(t, func([]byte) (string, sniffDecision) { return "", sniffTunnel }, func(string) (net.Conn, error) {
		return newBufferedTestConn(), nil
	})
	if err := c.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if _, err := c.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("write after close = %v", err)
	}
}

func TestLazySniffAddresses(t *testing.T) {
	local := &net.TCPAddr{IP: net.IPv4zero, Port: 1}
	remote := &net.TCPAddr{IP: net.IPv4(1, 2, 3, 4), Port: 443}
	c := newLazySniffConn(local, remote, nil, nil)
	if c.LocalAddr() != local {
		t.Fatal("LocalAddr mismatch")
	}
	if c.RemoteAddr() != remote {
		t.Fatal("RemoteAddr mismatch")
	}
}

func TestBlockQuicIsOffByDefault(t *testing.T) {
	SetBlockQuic(false)
	if quicBlocked() {
		t.Fatal("QUIC must not be blocked by default")
	}
	SetBlockQuic(true)
	if !quicBlocked() {
		t.Fatal("SetBlockQuic(true) did not take effect")
	}
	SetBlockQuic(false)
}

func TestNameLookupIsUsedForLiteralDestinations(t *testing.T) {
	SetNameLookup(func(addr netip.Addr) (string, bool) {
		if addr == netip.MustParseAddr("1.2.3.4") {
			return "known.example", true
		}
		return "", false
	})
	t.Cleanup(func() { SetNameLookup(nil) })
	_, _, _, names, _ := sniffSnapshot()
	if names == nil {
		t.Fatal("name lookup was not installed")
	}
	host, ok := names(netip.MustParseAddr("1.2.3.4"))
	if !ok || host != "known.example" {
		t.Fatalf("lookup = %q/%v", host, ok)
	}
}

func newTestSniffConn(t *testing.T, resolve func([]byte) (string, sniffDecision), open openFunc) *lazySniffConn {
	t.Helper()
	c := newLazySniffConn(
		&net.TCPAddr{IP: net.IPv4zero, Port: 1},
		&net.TCPAddr{IP: net.IPv4(1, 2, 3, 4), Port: 443},
		resolve,
		open,
	)
	c.timeout = 200 * time.Millisecond
	return c
}

type bufferedTestConn struct {
	mu     bytes.Buffer
	closed bool
}

func newBufferedTestConn() *bufferedTestConn { return &bufferedTestConn{} }

func (c *bufferedTestConn) Read(p []byte) (int, error)  { return 0, io.EOF }
func (c *bufferedTestConn) Write(p []byte) (int, error) { return c.mu.Write(p) }
func (c *bufferedTestConn) Close() error                { c.closed = true; return nil }
func (c *bufferedTestConn) LocalAddr() net.Addr         { return &net.TCPAddr{} }
func (c *bufferedTestConn) RemoteAddr() net.Addr        { return &net.TCPAddr{} }
func (c *bufferedTestConn) SetDeadline(time.Time) error { return nil }
func (c *bufferedTestConn) SetReadDeadline(time.Time) error {
	return nil
}
func (c *bufferedTestConn) SetWriteDeadline(time.Time) error { return nil }

type recordingConn struct {
	out *bytes.Buffer
}

func newRecordingConn(out *bytes.Buffer) *recordingConn { return &recordingConn{out: out} }

func (c *recordingConn) Read(p []byte) (int, error)  { return 0, io.EOF }
func (c *recordingConn) Write(p []byte) (int, error) { return c.out.Write(p) }
func (c *recordingConn) Close() error                { return nil }
func (c *recordingConn) LocalAddr() net.Addr         { return &net.TCPAddr{} }
func (c *recordingConn) RemoteAddr() net.Addr        { return &net.TCPAddr{} }
func (c *recordingConn) SetDeadline(time.Time) error { return nil }
func (c *recordingConn) SetReadDeadline(time.Time) error {
	return nil
}
func (c *recordingConn) SetWriteDeadline(time.Time) error { return nil }

func testClientHello(t *testing.T, serverName string) []byte {
	t.Helper()
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	go func() {
		_ = tls.Client(client, &tls.Config{
			ServerName:         serverName,
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS12,
		}).Handshake()
	}()
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4096)
	n, err := server.Read(buf)
	if err != nil {
		t.Fatalf("read client hello: %v", err)
	}
	return append([]byte(nil), buf[:n]...)
}

func TestNewSniffConnRoutesFromRealRules(t *testing.T) {
	cases := []struct {
		name     string
		rules    string
		helloFor string
		want     string
	}{
		{name: "proxy rule tunnels", rules: "proxy domain:tunnel.example\n", helloFor: "tunnel.example", want: "tunnel"},
		{name: "bypass rule is direct", rules: "bypass domain:local.example\n", helloFor: "local.example", want: "direct"},
		{name: "block rule blocks", rules: "block domain:bad.example\n", helloFor: "bad.example", want: "block"},
		{name: "unmatched tunnels", rules: "block domain:other.example\n", helloFor: "free.example", want: "tunnel"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := ruleFilter(t, tc.rules)
			SetGeoFilter(f, false)
			t.Cleanup(func() { SetGeoFilter(nil, false) })

			opened := make(chan struct{}, 1)
			SetMux(&tunnelMux{}, true)
			t.Cleanup(func() { SetMux(nil, true) })

			conn := newSniffConn(context.Background(), "1.2.3.4", 443,
				netip.MustParseAddr("1.2.3.4"), true, "1.2.3.4:443", sniffTunnel)
			lazy, ok := conn.(*lazySniffConn)
			if !ok {
				t.Fatalf("unexpected conn type %T", conn)
			}
			lazy.open = func(host string) (net.Conn, error) {
				opened <- struct{}{}
				return newBufferedTestConn(), nil
			}
			direct := make(chan struct{}, 1)
			lazy.direct = func() (net.Conn, error) {
				direct <- struct{}{}
				return newBufferedTestConn(), nil
			}

			SetNameLookup(nil)
			t.Cleanup(func() { SetNameLookup(nil) })

			hello := testClientHello(t, tc.helloFor)
			_, err := lazy.Write(hello)

			switch tc.want {
			case "tunnel":
				if err != nil {
					t.Fatalf("tunnel write: %v", err)
				}
				select {
				case <-opened:
				case <-time.After(2 * time.Second):
					t.Fatal("expected a tunnel connection")
				}
				select {
				case <-direct:
					t.Fatal("tunnel verdict dialed directly")
				default:
				}
			case "direct":
				if err != nil {
					t.Fatalf("direct write: %v", err)
				}
				select {
				case <-direct:
				case <-time.After(2 * time.Second):
					t.Fatal("expected a direct connection")
				}
			case "block":
				if !errors.Is(err, errSniffBlocked) {
					t.Fatalf("err = %v, want errSniffBlocked", err)
				}
			}
		})
	}
}
