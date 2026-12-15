package muxproxy

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"sync"
	"time"

	M "github.com/xjasonlyu/tun2socks/v2/metadata"
	"github.com/xjasonlyu/tun2socks/v2/proxy"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/netdial"
	"github.com/Esteviredzu/shampoore/internal/sniff"
)

var (
	mu           sync.RWMutex
	defaultMux   multiplexing.StreamMultiplexer
	defaultV4    = true
	filter       *geofilter.Filter
	blockUnknown bool

	blockQuic bool

	nameLookup func(netip.Addr) (string, bool)

	dnsHook dnsInterceptor
)

const (
	dialTimeout = 30 * time.Second
	udpTimeout  = 10 * time.Second

	dnsPort  = 53
	quicPort = 443
)

func quicBlocked() bool {
	mu.RLock()
	defer mu.RUnlock()
	return blockQuic
}

type dnsInterceptor interface {
	InterceptDNS(ctx context.Context, payload []byte) (reply []byte, handled bool)
}

func withTimeout(ctx context.Context, fallback time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, fallback)
}

func SetMux(m multiplexing.StreamMultiplexer, ipv4Only bool) {
	mu.Lock()
	defaultMux = m
	defaultV4 = ipv4Only
	mu.Unlock()
}

func SetGeoFilter(f *geofilter.Filter, unknown bool) {
	mu.Lock()
	filter = f
	blockUnknown = unknown
	mu.Unlock()
}

func SetBlockQuic(block bool) {
	mu.Lock()
	blockQuic = block
	mu.Unlock()
}

func SetNameLookup(fn func(netip.Addr) (string, bool)) {
	mu.Lock()
	nameLookup = fn
	mu.Unlock()
}

func SetDNSInterceptor(h dnsInterceptor) {
	mu.Lock()
	dnsHook = h
	mu.Unlock()
}

func ClearDNSInterceptor(h dnsInterceptor) {
	mu.Lock()
	if h == nil || dnsHook == h {
		dnsHook = nil
	}
	mu.Unlock()
}

func ClearIf(m multiplexing.StreamMultiplexer) {
	mu.Lock()
	defer mu.Unlock()
	if defaultMux == m {
		defaultMux = nil
		filter = nil
		blockUnknown = false
		nameLookup = nil
	}
}

func snapshot() (multiplexing.StreamMultiplexer, bool, *geofilter.Filter, bool, dnsInterceptor) {
	mu.RLock()
	defer mu.RUnlock()
	return defaultMux, defaultV4, filter, blockUnknown, dnsHook
}

func sniffSnapshot() (multiplexing.StreamMultiplexer, *geofilter.Filter, bool, func(netip.Addr) (string, bool), bool) {
	mu.RLock()
	defer mu.RUnlock()
	return defaultMux, filter, blockUnknown, nameLookup, blockQuic
}

func actionFor(f *geofilter.Filter, unknown bool, host string, addr netip.Addr) (geofilter.Action, bool) {
	decision, matched := decide(f, unknown, host, addr)
	if !matched {
		return "", false
	}
	return decision.Action, true
}

func decide(f *geofilter.Filter, unknown bool, host string, addr netip.Addr) (geofilter.Decision, bool) {
	if f == nil {
		return geofilter.Decision{}, false
	}
	if host != "" {
		if decision := f.Decide(geofilter.Query{Host: host}); decision.Matched {
			return decision, true
		}
	}
	if addr.IsValid() {
		if decision := f.Decide(geofilter.Query{Addr: addr}); decision.Matched {
			return decision, true
		}
	}
	if unknown {

		return geofilter.Decision{Action: geofilter.ActionBlock, Matched: true, Profile: blockUnknownProfile}, true
	}
	return geofilter.Decision{}, false
}

const blockUnknownProfile = "<block-unknown>"

var decisionLogf = log.Printf

const (
	decisionLogWindow = 30 * time.Second
	decisionLogMax    = 1024
)

var (
	decisionLogMu   sync.Mutex
	decisionLogSeen = make(map[string]time.Time, 64)
)

func logDecision(host string, addr netip.Addr, d geofilter.Decision) {
	if d.Action != geofilter.ActionBypass && d.Action != geofilter.ActionBlock {
		return
	}
	target := ""
	if addr.IsValid() {
		target = addr.String()
	}
	if host != "" {
		if target != "" {
			target = host + " (" + target + ")"
		} else {
			target = host
		}
	}
	if target == "" {
		target = "unknown destination"
	}

	key := string(d.Action) + "|" + target + "|" + d.Profile
	now := time.Now()
	decisionLogMu.Lock()
	if last, ok := decisionLogSeen[key]; ok && now.Sub(last) < decisionLogWindow {
		decisionLogMu.Unlock()
		return
	}
	if len(decisionLogSeen) >= decisionLogMax {
		decisionLogSeen = make(map[string]time.Time, 64)
	}
	decisionLogSeen[key] = now
	decisionLogMu.Unlock()

	decisionLogf("muxproxy: %s -> %s (profile %q)", target, d.Action, d.Profile)
}

func dialBypass(ctx context.Context, mux multiplexing.StreamMultiplexer, addr string, ipv4Only bool, host string, port int) (net.Conn, error) {
	network := "tcp"
	if ipv4Only {
		network = "tcp4"
	}
	conn, err := netdial.DialContext(ctx, network, addr)
	if err == nil {
		return conn, nil
	}
	if mux == nil {
		return nil, fmt.Errorf("muxproxy: bypass dial %s: %w", addr, err)
	}
	openCtx, cancel := withTimeout(ctx, dialTimeout)
	defer cancel()
	stream, oerr := mux.OpenStream(openCtx, map[string]any{
		"host": host,
		"port": port,
	})
	if oerr != nil {
		return nil, fmt.Errorf("muxproxy: bypass dial %s: %w (tunnel: %v)", addr, err, oerr)
	}
	log.Printf("muxproxy: bypass dial %s failed (%v), fell back to the tunnel", addr, err)
	return stream, nil
}

type MuxProxy struct{}

func (p *MuxProxy) DialContext(ctx context.Context, meta *M.Metadata) (net.Conn, error) {
	addr := meta.DestinationAddress()
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("muxproxy: split host:port: %w", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, fmt.Errorf("muxproxy: parse port: %w", err)
	}

	mux, ipv4Only, f, unknown, _ := snapshot()
	dstIP, hasIP := netipFromHost(host)

	if ipv4Only && hasIP && !dstIP.Is4() {
		return nil, fmt.Errorf("muxproxy: ipv6 rejected: %s", host)
	}

	if decision, matched := decide(f, unknown, "", dstIP); matched {
		logDecision("", dstIP, decision)
		switch decision.Action {
		case geofilter.ActionBlock:
			return nil, fmt.Errorf("muxproxy: destination blocked by rule: %s", host)
		case geofilter.ActionBypass:

			if !canDefer(f) {
				return dialBypass(ctx, mux, addr, ipv4Only, host, port)
			}
			if mux == nil {
				return nil, fmt.Errorf("muxproxy: mux not initialized")
			}

			return newSniffConn(ctx, host, port, dstIP, ipv4Only, addr, sniffDirect), nil
		}

	}

	if mux == nil {
		return nil, fmt.Errorf("muxproxy: mux not initialized")
	}

	if canDefer(f) && hasIP {
		return newSniffConn(ctx, host, port, dstIP, ipv4Only, addr, sniffTunnel), nil
	}

	openCtx, cancel := withTimeout(ctx, dialTimeout)
	defer cancel()
	stream, err := mux.OpenStream(openCtx, map[string]any{
		"host": host,
		"port": port,
	})
	if err != nil {
		return nil, fmt.Errorf("muxproxy: open stream: %w", err)
	}
	return stream, nil
}

func canDefer(f *geofilter.Filter) bool {
	return f != nil && f.HasDomainRules()
}

func newSniffConn(ctx context.Context, host string, port int, dstIP netip.Addr, ipv4Only bool, addr string, fallback sniffDecision) net.Conn {
	mux, f, unknown, names, _ := sniffSnapshot()
	dialCtx := ctx
	conn := newLazySniffConn(
		&net.TCPAddr{IP: net.IPv4zero},
		&net.TCPAddr{IP: dstIP.AsSlice(), Port: port},
		func(prefix []byte) (string, sniffDecision) {
			name := sniffedName(prefix)
			if name == "" && names != nil {
				name, _ = names(dstIP)
			}
			if name == "" {

				return "", fallback
			}
			decision, matched := decide(f, unknown, name, dstIP)
			if !matched {
				return name, fallback
			}
			logDecision(name, dstIP, decision)
			switch decision.Action {
			case geofilter.ActionBlock:
				return name, sniffBlock
			case geofilter.ActionBypass:
				return name, sniffDirect
			default:

				return name, sniffTunnel
			}
		},
		func(name string) (net.Conn, error) {
			if mux == nil {
				return nil, fmt.Errorf("muxproxy: mux not initialized")
			}
			openCtx, cancel := withTimeout(dialCtx, dialTimeout)
			defer cancel()
			return mux.OpenStream(openCtx, map[string]any{
				"host": host,
				"port": port,
			})
		},
	)
	conn.direct = func() (net.Conn, error) {
		return dialBypass(dialCtx, mux, addr, ipv4Only, host, port)
	}
	return conn
}

func (p *MuxProxy) DialUDP(meta *M.Metadata) (net.PacketConn, error) {
	addr := meta.DestinationAddress()
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("muxproxy: udp split: %w", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, fmt.Errorf("muxproxy: udp parse port: %w", err)
	}

	mux, ipv4Only, f, unknown, hook := snapshot()
	dstIP, hasIP := netipFromHost(host)

	if ipv4Only && hasIP && !dstIP.Is4() {
		return nil, fmt.Errorf("muxproxy: udp ipv6 rejected: %s", host)
	}

	if port == dnsPort && hook != nil {
		conn := newDNSPacketConn(hook)

		conn.SetLocalAddr(&net.UDPAddr{IP: dstIP.AsSlice(), Port: dnsPort})
		return conn, nil
	}

	if port == quicPort && quicBlocked() {
		return nil, fmt.Errorf("muxproxy: udp destination blocked by block_quic: %s", host)
	}

	if decision, matched := decide(f, unknown, "", dstIP); matched {
		logDecision("", dstIP, decision)
		switch decision.Action {
		case geofilter.ActionBlock:
			return nil, fmt.Errorf("muxproxy: udp destination blocked by rule: %s", host)
		case geofilter.ActionBypass:
			network := "udp"
			if ipv4Only {
				network = "udp4"
			}
			pc, err := netdial.ListenPacket(context.Background(), network, ":0")
			if err == nil || mux == nil {
				return pc, err
			}

			log.Printf("muxproxy: bypass udp listen %s failed (%v), fell back to the tunnel", addr, err)
		}

	}

	if mux == nil {
		return nil, fmt.Errorf("muxproxy: mux not initialized")
	}

	openCtx, cancel := withTimeout(context.Background(), udpTimeout)
	defer cancel()
	stream, err := mux.OpenStream(openCtx, map[string]any{
		"host": host,
		"port": port,
		"udp":  true,
	})
	if err != nil {

		stream, err = openDatagramStream(mux, host, port)
		if err != nil {
			return nil, fmt.Errorf("muxproxy: udp open stream: %w", err)
		}
	}

	return newDatagramStream(stream, datagramAddr(addr)), nil
}

func sniffedName(prefix []byte) string {
	if len(prefix) == 0 {
		return ""
	}
	res, err := sniff.Sniff(prefix)
	if err != nil {
		return ""
	}
	return res.Host
}

func netipFromHost(host string) (netip.Addr, bool) {
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

func Parse(_ *url.URL) (proxy.Proxy, error) {
	return &MuxProxy{}, nil
}

func init() {
	proxy.RegisterProtocol("mux", Parse)
}
