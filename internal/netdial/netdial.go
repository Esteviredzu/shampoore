package netdial

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	dialTimeout      = 30 * time.Second
	resolveTimeout   = 5 * time.Second
	idleConnTimeout  = 90 * time.Second
	tlsHandshakeTime = 10 * time.Second

	happyEyeballsDelay = 250 * time.Millisecond

	TUNMark = 0x5348

	protectWarnWindow = 5 * time.Minute
)

type Protector func(fd int) bool

var (
	mu        sync.RWMutex
	protector Protector
	marker    atomic.Int32

	defaultTransportOnce sync.Once

	defaultResolverOnce sync.Once

	warnLogf = log.Printf

	protectWarnMu sync.Mutex
	protectWarnAt time.Time
)

func warnUnprotected() {
	now := time.Now()
	protectWarnMu.Lock()
	if !protectWarnAt.IsZero() && now.Sub(protectWarnAt) < protectWarnWindow {
		protectWarnMu.Unlock()
		return
	}
	protectWarnAt = now
	protectWarnMu.Unlock()

	warnLogf("netdial: direct socket is unprotected (no VpnService.protect and no SO_MARK); " +
		"on Android it will be routed back into the TUN device — call Mobile.setSocketProtector before starting the VPN")
}

func resetUnprotectedWarning() {
	protectWarnMu.Lock()
	protectWarnAt = time.Time{}
	protectWarnMu.Unlock()
}

func SetMarker(mark int) {
	if mark < 0 {
		mark = 0
	}
	marker.Store(int32(mark))
}

func MarkerEnabled() bool { return marker.Load() != 0 }

func EnableTUNMarker() bool {
	SetMarker(TUNMark)
	lc := net.ListenConfig{Control: Control}
	pc, err := lc.ListenPacket(context.Background(), "udp", "127.0.0.1:0")
	if err != nil {
		SetMarker(0)
		return false
	}
	_ = pc.Close()
	return true
}

func SetProtector(p Protector) {
	mu.Lock()
	protector = p
	mu.Unlock()
}

func Control(_, _ string, c syscall.RawConn) error {
	mu.RLock()
	p := protector
	mu.RUnlock()
	if p == nil {
		if mark := marker.Load(); mark != 0 {
			var markErr error
			if err := c.Control(func(fd uintptr) {
				markErr = setSocketMark(int(fd), int(mark))
			}); err != nil {
				return err
			}
			return markErr
		}
		return nil
	}
	var protectErr error
	if err := c.Control(func(fd uintptr) {
		if !p(int(fd)) {
			protectErr = errors.New("netdial: socket protect failed")
			return
		}
		if mark := marker.Load(); mark != 0 {
			if err := setSocketMark(int(fd), int(mark)); err != nil {
				protectErr = err
			}
		}
	}); err != nil {
		return err
	}
	return protectErr
}

func DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if !protected() {
		warnUnprotected()
	}
	d := net.Dialer{
		Timeout:       dialTimeout,
		FallbackDelay: happyEyeballsDelay,
		Control:       Control,
	}
	return d.DialContext(ctx, network, address)
}

func protected() bool {
	mu.RLock()
	p := protector
	mu.RUnlock()
	return p != nil || marker.Load() != 0
}

func ListenPacket(ctx context.Context, network, address string) (net.PacketConn, error) {
	if !protected() {
		warnUnprotected()
	}
	lc := net.ListenConfig{Control: Control}
	return lc.ListenPacket(ctx, network, address)
}

var ErrAllAddressesExcluded = errors.New("netdial: every resolved address is excluded")

func DialContextExcluding(ctx context.Context, network, addr string, exclude map[string]bool, maxSegment int) (net.Conn, error) {
	if len(exclude) == 0 && maxSegment <= 0 {
		return DialContext(ctx, network, addr)
	}
	if !protected() {
		warnUnprotected()
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return DialContext(ctx, network, addr)
	}

	addrs := []string{addr}
	if net.ParseIP(host) == nil {
		var ips []net.IPAddr
		if r := platformResolver(); r != nil {
			ips, err = r.LookupIPAddr(ctx, host)
		} else {
			ips, err = net.DefaultResolver.LookupIPAddr(ctx, host)
		}
		if err != nil {
			return nil, err
		}
		addrs = addrs[:0]
		for _, ip := range ips {
			candidate := net.JoinHostPort(ip.IP.String(), port)
			if exclude[candidate] {
				continue
			}
			addrs = append(addrs, candidate)
		}
		if len(addrs) == 0 {
			return nil, ErrAllAddressesExcluded
		}
	} else if exclude[addr] {
		return nil, ErrAllAddressesExcluded
	}

	control := Control
	if maxSegment > 0 {
		base := control
		control = func(network, address string, c syscall.RawConn) error {
			if err := base(network, address, c); err != nil {
				return err
			}
			return setTCPMaxSegment(c, maxSegment)
		}
	}
	d := net.Dialer{
		Timeout:       dialTimeout,
		FallbackDelay: happyEyeballsDelay,
		Control:       control,
	}
	var firstErr error
	for _, candidate := range addrs {
		conn, err := d.DialContext(ctx, network, candidate)
		if err == nil {
			return conn, nil
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	if firstErr == nil {
		firstErr = ErrAllAddressesExcluded
	}
	return nil, firstErr
}

func NewHTTPTransport() *http.Transport {
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   100,
		IdleConnTimeout:       idleConnTimeout,
		TLSHandshakeTimeout:   tlsHandshakeTime,
		ExpectContinueTimeout: time.Second,
	}
}

func InstallDefaultTransport() {
	defaultTransportOnce.Do(func() {
		http.DefaultTransport = NewHTTPTransport()
	})
}

func InstallDefaultResolver() {
	defaultResolverOnce.Do(func() {
		installPlatformDefaultResolver()
	})
}

func InstallDefaultDialers() {
	InstallDefaultTransport()
	InstallDefaultResolver()
	installDefaultWebSocketDialer()
}

func ResolveIPv4(ctx context.Context, host string) []string {
	host = strings.TrimSpace(host)
	if host == "" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			return []string{v4.String()}
		}
		return nil
	}

	rctx := ctx
	if rctx == nil {
		rctx = context.Background()
	}
	if _, ok := rctx.Deadline(); !ok {
		var cancel context.CancelFunc
		rctx, cancel = context.WithTimeout(rctx, resolveTimeout)
		defer cancel()
	}

	resolver := platformResolver()
	ips, err := resolver.LookupIP(rctx, "ip4", host)
	if err != nil {
		ips, err = net.DefaultResolver.LookupIP(rctx, "ip4", host)
	}
	if err != nil {
		return nil
	}
	seen := make(map[string]struct{}, len(ips))
	out := make([]string, 0, len(ips))
	for _, ip := range ips {
		v4 := ip.To4()
		if v4 == nil {
			continue
		}
		s := v4.String()
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
