package muxproxy

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/xjasonlyu/tun2socks/v2/metadata"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
)

type tunnelMux struct {
	opens atomic.Int32
	last  map[string]any
}

func (m *tunnelMux) Start(context.Context) error { return nil }
func (m *tunnelMux) Stop(context.Context) error  { return nil }

func (m *tunnelMux) OpenStream(_ context.Context, meta map[string]any) (multiplexing.Stream, error) {
	m.opens.Add(1)
	m.last = meta
	return &streamConn{bufferedTestConn: newBufferedTestConn()}, nil
}

func (m *tunnelMux) AcceptStream(context.Context) (multiplexing.Stream, error) {
	return nil, errors.New("not used")
}

type streamConn struct {
	*bufferedTestConn
}

func (c *streamConn) ID() string               { return "test-stream" }
func (c *streamConn) Metadata() map[string]any { return nil }
func (c *streamConn) Closed() bool             { return c.closed }

func tcpMeta(addr string) *M.Metadata {
	ap := netip.MustParseAddrPort(addr)
	return &M.Metadata{
		Network: M.TCP,
		DstIP:   ap.Addr(),
		DstPort: ap.Port(),
	}
}

func udpMeta(addr string) *M.Metadata {
	ap := netip.MustParseAddrPort(addr)
	return &M.Metadata{
		Network: M.UDP,
		DstIP:   ap.Addr(),
		DstPort: ap.Port(),
	}
}

func TestProxyRuleTunnelsInsteadOfBlocking(t *testing.T) {
	withFilter(t, "proxy 10.0.0.0/8\n", false)
	mux := &tunnelMux{}
	SetMux(mux, true)
	t.Cleanup(func() { SetMux(nil, true) })

	conn, err := (&MuxProxy{}).DialContext(context.Background(), tcpMeta("10.1.2.3:443"))
	if err != nil {
		t.Fatalf("proxy rule was rejected: %v", err)
	}
	_ = conn.Close()
	if mux.opens.Load() != 1 {
		t.Fatalf("tunnel opened %d times, want 1", mux.opens.Load())
	}
}

func TestBlockRuleRejectsDirectDial(t *testing.T) {
	withFilter(t, "block 10.0.0.0/8\n", false)
	mux := &tunnelMux{}
	SetMux(mux, true)
	t.Cleanup(func() { SetMux(nil, true) })

	if _, err := (&MuxProxy{}).DialContext(context.Background(), tcpMeta("10.1.2.3:443")); err == nil {
		t.Fatal("block rule did not reject the destination")
	}
	if mux.opens.Load() != 0 {
		t.Fatal("blocked destination reached the tunnel")
	}
}

func TestBypassRuleDialsDirectly(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		if c, aerr := ln.Accept(); aerr == nil {
			_ = c.Close()
		}
	}()

	withFilter(t, "bypass 127.0.0.1/32\n", false)
	mux := &tunnelMux{}
	SetMux(mux, false)
	t.Cleanup(func() { SetMux(nil, true) })

	conn, err := (&MuxProxy{}).DialContext(context.Background(), tcpMeta(ln.Addr().String()))
	if err != nil {
		t.Fatalf("bypass dial: %v", err)
	}
	_ = conn.Close()
	if mux.opens.Load() != 0 {
		t.Fatal("bypass rule used the tunnel")
	}
}

func TestUDPProxyRuleTunnelsAndBlockDenies(t *testing.T) {
	withFilter(t, "proxy 10.0.0.0/8\nblock 192.168.0.0/16\n", false)
	mux := &tunnelMux{}
	SetMux(mux, true)
	t.Cleanup(func() { SetMux(nil, true) })

	pc, err := (&MuxProxy{}).DialUDP(udpMeta("10.1.2.3:443"))
	if err != nil {
		t.Fatalf("udp proxy rule was rejected: %v", err)
	}
	_ = pc.Close()
	if mux.opens.Load() != 1 {
		t.Fatalf("udp tunnel opened %d times, want 1", mux.opens.Load())
	}

	if _, err := (&MuxProxy{}).DialUDP(udpMeta("192.168.1.5:443")); err == nil {
		t.Fatal("udp block rule did not reject the destination")
	}
}

func TestUnmatchedTCPDestinationTunnels(t *testing.T) {
	dir := t.TempDir()
	if err := writeRuleFiles(dir, "block 10.0.0.0/8\n"); err != nil {
		t.Fatal(err)
	}
	f := geofilter.NewFilter(geofilter.ActionBypass)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	SetGeoFilter(f, false)
	t.Cleanup(func() { SetGeoFilter(nil, false) })

	mux := &tunnelMux{}
	SetMux(mux, true)
	t.Cleanup(func() { SetMux(nil, true) })

	conn, err := (&MuxProxy{}).DialContext(context.Background(), tcpMeta("8.8.8.8:443"))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = conn.Close()
	if mux.opens.Load() != 1 {
		t.Fatalf("unmatched destination opened %d tunnel streams, want 1", mux.opens.Load())
	}
}

func TestBypassIPFastPathFallsBackToTunnel(t *testing.T) {

	withFilter(t, "bypass 127.0.0.1/32\n", false)
	mux := &tunnelMux{}
	SetMux(mux, true)
	t.Cleanup(func() { SetMux(nil, true) })

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	conn, err := (&MuxProxy{}).DialContext(context.Background(), tcpMeta(addr))
	if err != nil {
		t.Fatalf("bypass fallback failed: %v", err)
	}
	_ = conn.Close()
	if mux.opens.Load() != 1 {
		t.Fatalf("tunnel opened %d times, want 1 after a failed direct dial", mux.opens.Load())
	}
}

func TestBypassIPRespectsLaterDomainRule(t *testing.T) {
	withFilter(t, "bypass 1.0.0.0/8\nproxy domain:private.example\n", false)
	mux := &tunnelMux{}
	SetMux(mux, true)
	t.Cleanup(func() { SetMux(nil, true) })
	SetNameLookup(nil)
	t.Cleanup(func() { SetNameLookup(nil) })

	conn, err := (&MuxProxy{}).DialContext(context.Background(), tcpMeta("1.2.3.4:443"))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	lazy, ok := conn.(*lazySniffConn)
	if !ok {
		t.Fatalf("domain rules present, want a lazy sniff conn, got %T", conn)
	}
	direct := make(chan struct{}, 1)
	lazy.direct = func() (net.Conn, error) {
		direct <- struct{}{}
		return newBufferedTestConn(), nil
	}

	if _, err := lazy.Write(testClientHello(t, "private.example")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if mux.opens.Load() != 1 {
		t.Fatalf("tunnel opened %d times, want 1 for a domain proxy rule", mux.opens.Load())
	}
	select {
	case <-direct:
		t.Fatal("the address bypass rule outran the domain proxy rule")
	default:
	}
}

func TestBypassIPKeepsDirectForUnsniffableProtocol(t *testing.T) {
	withFilter(t, "bypass 1.0.0.0/8\nproxy domain:private.example\n", false)
	mux := &tunnelMux{}
	SetMux(mux, true)
	t.Cleanup(func() { SetMux(nil, true) })
	SetNameLookup(nil)
	t.Cleanup(func() { SetNameLookup(nil) })

	conn, err := (&MuxProxy{}).DialContext(context.Background(), tcpMeta("1.2.3.4:22"))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	lazy, ok := conn.(*lazySniffConn)
	if !ok {
		t.Fatalf("want a lazy sniff conn, got %T", conn)
	}
	direct := make(chan struct{}, 1)
	lazy.direct = func() (net.Conn, error) {
		direct <- struct{}{}
		return newBufferedTestConn(), nil
	}

	if _, err := lazy.Write([]byte("SSH-2.0-OpenSSH_9.6\r\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case <-direct:
	case <-time.After(2 * time.Second):
		t.Fatal("an unsniffable protocol lost the address-level bypass")
	}
	if mux.opens.Load() != 0 {
		t.Fatalf("unsniffable protocol opened %d tunnel streams, want 0", mux.opens.Load())
	}
}
