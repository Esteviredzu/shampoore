package egress

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

func startEcho(t *testing.T) (string, int, func()) {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	return host, port, func() { _ = ln.Close() }
}

func TestDialReachesEchoServer(t *testing.T) {
	host, port, stop := startEcho(t)
	defer stop()

	d := &Dialer{}
	conn, err := d.Dial(context.Background(), host, port)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "hello" {
		t.Fatalf("echo = %q", buf)
	}
}

func TestDialBlocksNameBeforeResolving(t *testing.T) {
	var lookups atomic.Int32
	d := &Dialer{
		Lookup: func(ctx context.Context, host string) ([]netip.Addr, error) {
			lookups.Add(1)
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		},
		Decide: DeciderFunc(func(host string, addr netip.Addr) bool {
			return host == "blocked.example"
		}),
	}
	_, err := d.Dial(context.Background(), "blocked.example", 80)
	if !errors.Is(err, ErrBlocked) {
		t.Fatalf("err = %v, want ErrBlocked", err)
	}
	if lookups.Load() != 0 {
		t.Fatalf("blocked name caused %d lookups", lookups.Load())
	}
}

func TestDialFailsClosedWhenAnyResolvedAddressIsBlocked(t *testing.T) {
	host, port, stop := startEcho(t)
	defer stop()

	blocked := netip.MustParseAddr("203.0.113.9")
	d := &Dialer{
		Lookup: func(ctx context.Context, name string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr(host), blocked}, nil
		},
		Decide: DeciderFunc(func(name string, addr netip.Addr) bool {
			return addr == blocked
		}),
	}
	_, err := d.Dial(context.Background(), "dual.example", port)
	if !errors.Is(err, ErrBlocked) {
		t.Fatalf("err = %v, want ErrBlocked", err)
	}
}

func TestDialDoesNotConnectToBlockedLiteral(t *testing.T) {
	host, port, stop := startEcho(t)
	defer stop()

	var connects atomic.Int32
	d := &Dialer{
		Decide: DeciderFunc(func(name string, addr netip.Addr) bool {
			if addr.IsValid() {
				connects.Add(1)
			}
			return addr == netip.MustParseAddr(host)
		}),
	}
	_, err := d.Dial(context.Background(), host, port)
	if !errors.Is(err, ErrBlocked) {
		t.Fatalf("err = %v, want ErrBlocked", err)
	}

	if connects.Load() == 0 {
		t.Fatal("decider was never consulted")
	}
}

func TestControlGuardRejectsUncheckedAddress(t *testing.T) {

	blocked := netip.MustParseAddr("198.51.100.7")
	d := &Dialer{
		Decide: DeciderFunc(func(name string, addr netip.Addr) bool { return addr == blocked }),
	}

	guard := d.controlWith("tcp4")
	err := guard("tcp4", blocked.String()+":443", nil)
	if !errors.Is(err, ErrBlocked) {
		t.Fatalf("guard err = %v, want ErrBlocked", err)
	}

	allowed := netip.MustParseAddr("127.0.0.1")
	if err := guard("tcp4", allowed.String()+":443", nil); err != nil {
		t.Fatalf("allowed address was rejected: %v", err)
	}
}

func TestControlGuardRefusesUnparsableAddress(t *testing.T) {
	d := &Dialer{Decide: DeciderFunc(func(string, netip.Addr) bool { return false })}
	guard := d.controlWith("tcp")
	if err := guard("tcp", "not-an-ip:443", nil); !errors.Is(err, ErrBlocked) {
		t.Fatalf("unparsed address err = %v, want ErrBlocked", err)
	}
}

func TestDialIPv4OnlyFiltersResolution(t *testing.T) {
	host, port, stop := startEcho(t)
	defer stop()

	d := &Dialer{
		IPV4Only: true,
		Lookup: func(ctx context.Context, name string) ([]netip.Addr, error) {
			return []netip.Addr{
				netip.MustParseAddr("2001:db8::1"),
				netip.MustParseAddr(host),
			}, nil
		},
	}
	conn, err := d.Dial(context.Background(), "dual.example", port)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = conn.Close()
}

func TestDialRejectsEmptyResolution(t *testing.T) {
	d := &Dialer{
		Lookup: func(ctx context.Context, name string) ([]netip.Addr, error) {
			return nil, nil
		},
	}
	if _, err := d.Dial(context.Background(), "empty.example", 80); !errors.Is(err, ErrNoAddress) {
		t.Fatalf("err = %v, want ErrNoAddress", err)
	}
}

func TestDialPropagatesResolveError(t *testing.T) {
	d := &Dialer{
		Lookup: func(ctx context.Context, name string) ([]netip.Addr, error) {
			return nil, errors.New("nxdomain")
		},
	}
	if _, err := d.Dial(context.Background(), "missing.example", 80); err == nil {
		t.Fatal("resolve error was swallowed")
	}
}

func TestDialRejectsBadInput(t *testing.T) {
	d := &Dialer{}
	if _, err := d.Dial(context.Background(), "", 80); err == nil {
		t.Fatal("empty host was accepted")
	}
	if _, err := d.Dial(context.Background(), "127.0.0.1", 0); err == nil {
		t.Fatal("zero port was accepted")
	}
	if _, err := d.Dial(context.Background(), "127.0.0.1", 70000); err == nil {
		t.Fatal("out-of-range port was accepted")
	}
}

func TestDialerWithoutDeciderAllowsEverything(t *testing.T) {
	host, port, stop := startEcho(t)
	defer stop()
	d := &Dialer{}
	conn, err := d.Dial(context.Background(), host, port)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = conn.Close()
}

func TestDialRespectsContextCancellation(t *testing.T) {
	d := &Dialer{
		Lookup: func(ctx context.Context, name string) ([]netip.Addr, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := d.Dial(ctx, "slow.example", 80); err == nil {
		t.Fatal("cancelled context was ignored")
	}
}

func TestDialTimeoutIsBounded(t *testing.T) {
	d := &Dialer{Timeout: 50 * time.Millisecond}

	start := time.Now()
	_, err := d.Dial(context.Background(), "192.0.2.1", 9)
	if err == nil {
		t.Fatal("dial to TEST-NET unexpectedly succeeded")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("dial took %v, timeout was not applied", elapsed)
	}
}

type matchedDecider struct {
	block map[string]bool
	hit   atomic.Int32
}

func (m *matchedDecider) Blocking(host string, addr netip.Addr) bool {
	return m.block[host] || m.block[addr.String()]
}

func (m *matchedDecider) Decide(host string, addr netip.Addr) (shrules.Action, bool) {
	m.hit.Add(1)
	if m.block[host] || m.block[addr.String()] {
		return shrules.ActionBlock, true
	}
	return "", false
}

func TestAllowListStillResolvesBeforeDeciding(t *testing.T) {
	host, port, stop := startEcho(t)
	defer stop()

	d := &Dialer{
		Decide: &matchedDecider{block: map[string]bool{}},
		Lookup: func(ctx context.Context, name string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr(host)}, nil
		},
	}
	conn, err := d.Dial(context.Background(), "allowed.example", port)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = conn.Close()
}

func TestMatchedNameBlockSkipsResolution(t *testing.T) {
	var lookups atomic.Int32
	decider := &matchedDecider{block: map[string]bool{"blocked.example": true}}
	d := &Dialer{
		Decide: decider,
		Lookup: func(ctx context.Context, name string) ([]netip.Addr, error) {
			lookups.Add(1)
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		},
	}
	if _, err := d.Dial(context.Background(), "blocked.example", 443); !errors.Is(err, ErrBlocked) {
		t.Fatalf("err = %v, want ErrBlocked", err)
	}
	if lookups.Load() != 0 {
		t.Fatalf("blocked name caused %d lookups", lookups.Load())
	}
}
