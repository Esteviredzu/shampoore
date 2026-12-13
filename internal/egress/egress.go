package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"syscall"
	"time"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

var ErrBlocked = errors.New("egress: destination blocked by rule")

var ErrNoAddress = errors.New("egress: destination resolved to no usable address")

const (
	defaultDialTimeout  = 30 * time.Second
	defaultResolveLimit = 10 * time.Second
)

type Decider interface {
	Blocking(host string, addr netip.Addr) bool
}

type DeciderFunc func(host string, addr netip.Addr) bool

func (f DeciderFunc) Blocking(host string, addr netip.Addr) bool { return f(host, addr) }

type Dialer struct {
	Decide Decider

	Lookup func(ctx context.Context, host string) ([]netip.Addr, error)

	IPV4Only bool

	Timeout time.Duration

	ResolveTimeout time.Duration

	Control func(network, address string, c syscall.RawConn) error

	Resolve func(ctx context.Context, host string) ([]netip.Addr, error)
}

func (d *Dialer) Dial(ctx context.Context, host string, port int) (net.Conn, error) {
	if host == "" {
		return nil, errors.New("egress: empty destination")
	}
	if port <= 0 || port > 65535 {
		return nil, fmt.Errorf("egress: invalid port %d", port)
	}

	if addr, err := netip.ParseAddr(host); err == nil {
		addr = addr.Unmap()
		if err := d.check(host, addr); err != nil {
			return nil, err
		}
		return d.dialAddr(ctx, net.JoinHostPort(addr.String(), itoa(port)))
	}

	if err := d.checkMatched(host); err != nil {
		return nil, err
	}

	addrs, err := d.resolve(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNoAddress, host)
	}

	for _, addr := range addrs {
		if err := d.check(host, addr); err != nil {
			return nil, err
		}
	}

	var lastErr error
	for _, addr := range addrs {
		conn, err := d.dialAddr(ctx, net.JoinHostPort(addr.String(), itoa(port)))
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("%w: %s", ErrNoAddress, host)
	}
	return nil, lastErr
}

func (d *Dialer) DialAddr(ctx context.Context, addr netip.Addr, port int, host string) (net.Conn, error) {
	addr = addr.Unmap()
	if err := d.check(host, addr); err != nil {
		return nil, err
	}
	return d.dialAddr(ctx, net.JoinHostPort(addr.String(), itoa(port)))
}

func (d *Dialer) checkMatched(host string) error {
	if d == nil || d.Decide == nil {
		return nil
	}
	if matcher, ok := d.Decide.(MatchedDecider); ok {
		if action, matched := matcher.Decide(host, netip.Addr{}); matched && action != shrules.ActionBypass {
			return fmt.Errorf("%w: %s", ErrBlocked, host)
		}
		return nil
	}
	return d.check(host, netip.Addr{})
}

type MatchedDecider interface {
	Decide(host string, addr netip.Addr) (shrules.Action, bool)
}

func (d *Dialer) Check(host string, addr netip.Addr) error {
	return d.check(host, addr)
}

func (d *Dialer) check(host string, addr netip.Addr) error {
	if d == nil || d.Decide == nil {
		return nil
	}
	if d.Decide.Blocking(host, addr) {
		if host != "" {
			return fmt.Errorf("%w: %s", ErrBlocked, host)
		}
		return fmt.Errorf("%w: %s", ErrBlocked, addr)
	}
	return nil
}

func (d *Dialer) resolve(ctx context.Context, host string) ([]netip.Addr, error) {
	if d.Resolve != nil {
		return d.Resolve(ctx, host)
	}
	lookup := d.Lookup
	if lookup == nil {
		lookup = defaultLookup
	}
	timeout := d.ResolveTimeout
	if timeout <= 0 {
		timeout = defaultResolveLimit
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	raw, err := lookup(rctx, host)
	if err != nil {
		return nil, fmt.Errorf("egress: resolve %s: %w", host, err)
	}
	out := make([]netip.Addr, 0, len(raw))
	seen := make(map[netip.Addr]struct{}, len(raw))
	for _, addr := range raw {
		if !addr.IsValid() {
			continue
		}
		addr = addr.Unmap()
		if d.IPV4Only && !addr.Is4() {
			continue
		}
		if _, dup := seen[addr]; dup {
			continue
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNoAddress, host)
	}
	return out, nil
}

func defaultLookup(ctx context.Context, host string) ([]netip.Addr, error) {
	addrs, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, err
	}
	return addrs, nil
}

func (d *Dialer) dialAddr(ctx context.Context, address string) (net.Conn, error) {
	network := "tcp"
	if d.IPV4Only {
		network = "tcp4"
	}
	timeout := d.Timeout
	if timeout <= 0 {
		timeout = defaultDialTimeout
	}
	dialer := net.Dialer{
		Timeout:       timeout,
		FallbackDelay: 250 * time.Millisecond,
		Control:       d.controlWith(network),
	}
	return dialer.DialContext(ctx, network, address)
}

func (d *Dialer) controlWith(_ string) func(network, address string, c syscall.RawConn) error {
	return func(network, address string, c syscall.RawConn) error {
		if d.Control != nil {
			if err := d.Control(network, address, c); err != nil {
				return err
			}
		}
		if d.Decide == nil {
			return nil
		}
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return nil
		}
		addr, err := netip.ParseAddr(host)
		if err != nil {

			return fmt.Errorf("%w: unparsed dial address %q", ErrBlocked, address)
		}
		if d.Decide.Blocking("", addr.Unmap()) {
			return fmt.Errorf("%w: %s", ErrBlocked, addr)
		}
		return nil
	}
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var buf [8]byte
	i := len(buf)
	neg := v < 0
	if neg {
		v = -v
	}
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
