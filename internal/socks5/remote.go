package socks5

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/egress"
	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/shrules"
	"github.com/Esteviredzu/shampoore/internal/userlimit"
)

var udpIdleTimeout = 60 * time.Second

const (
	remoteResolveTimeout = 10 * time.Second

	remoteProbeExit       = "exit"
	remoteProbeNet        = "net"
	remoteProbeReply      = "ok\n"
	remoteProbeErrPrefix  = "err:"
	remoteProbeNetTimeout = 3 * time.Second

	udpWriteTimeout       = 10 * time.Second
	remoteProbeMinSpacing = 100 * time.Millisecond

	remoteProbeNetMinSpacing = time.Second
)

var remoteProbeNetTarget = "1.1.1.1:443"

func dialTCP(ctx context.Context, target string, ipv4Only bool, upstream string) (net.Conn, error) {
	if upstream != "" {
		up, err := parseSocks5Upstream(upstream)
		if err != nil {
			return nil, err
		}
		if up != nil {
			return dialSocks5TCP(ctx, up, target)
		}
	}
	network := "tcp"
	if ipv4Only {
		network = "tcp4"
	}
	dialer := net.Dialer{Timeout: 30 * time.Second}
	return dialer.DialContext(ctx, network, target)
}

func dialUDP(ctx context.Context, target, upstream string) (net.Conn, error) {
	if upstream != "" {
		up, err := parseSocks5Upstream(upstream)
		if err != nil {
			return nil, err
		}
		if up != nil {
			return dialSocks5UDP(ctx, up, target)
		}
	}
	dialer := net.Dialer{Timeout: 30 * time.Second}
	return dialer.DialContext(ctx, "udp", target)
}

type RemoteHandler struct {
	mux       multiplexing.StreamMultiplexer
	logger    logging.ContextLogger
	chunkSize int
	ipv4Only  bool

	cfgMu         sync.RWMutex
	filter        *geofilter.Filter
	blockUnknown  bool
	sniff         bool
	sniffTimeout  time.Duration
	sniffLimit    int
	exitUpstreams map[string]string
	lookupIP      func(context.Context, string) ([]net.IP, error)
	dns           *dnsCache

	mu      sync.Mutex
	streams map[multiplexing.Stream]struct{}

	limitMu sync.RWMutex
	limits  *userlimit.Registry

	probeMu       sync.Mutex
	lastExitProbe time.Time
	lastNetProbe  time.Time

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (s *RemoteHandler) SetGeoFilter(filter *geofilter.Filter, blockUnknown bool) {
	s.cfgMu.Lock()
	s.filter = filter
	s.blockUnknown = blockUnknown
	s.cfgMu.Unlock()
}

func (s *RemoteHandler) SetSniff(enabled bool) {
	s.cfgMu.Lock()
	s.sniff = enabled
	s.cfgMu.Unlock()
}

func (s *RemoteHandler) SetSniffBounds(timeout time.Duration, limit int) {
	s.cfgMu.Lock()
	s.sniffTimeout = timeout
	s.sniffLimit = limit
	s.cfgMu.Unlock()
}

func (s *RemoteHandler) sniffConfig() (bool, time.Duration, int) {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.sniff, s.sniffTimeout, s.sniffLimit
}

func (s *RemoteHandler) egressDialer() *egress.Dialer {
	s.cfgMu.RLock()
	filter := s.filter
	blockUnknown := s.blockUnknown
	s.cfgMu.RUnlock()
	d := &egress.Dialer{
		IPV4Only: s.ipv4Only,
		Lookup: func(ctx context.Context, host string) ([]netip.Addr, error) {
			ips, err := s.resolveDestinationIPs(ctx, host)
			if err != nil {
				return nil, err
			}
			out := make([]netip.Addr, 0, len(ips))
			for _, ip := range ips {
				if addr := addrFromIP(ip); addr.IsValid() {
					out = append(out, addr)
				}
			}
			return out, nil
		},
	}
	if filter != nil && (blockUnknown || filter.Active()) {
		d.Decide = filterDecider{filter: filter, blockUnknown: blockUnknown}
	}
	return d
}

type filterDecider struct {
	filter       *geofilter.Filter
	blockUnknown bool
}

func (d filterDecider) Blocking(host string, addr netip.Addr) bool {
	decision := d.filter.Decide(geofilter.Query{Host: host, Addr: addr, Default: geofilter.ActionBypass})
	if decision.Matched {
		return decision.Action == geofilter.ActionBlock
	}
	return d.blockUnknown
}

func (d filterDecider) Decide(host string, addr netip.Addr) (shrules.Action, bool) {
	decision := d.filter.Decide(geofilter.Query{Host: host, Addr: addr, Default: geofilter.ActionBypass})
	return decision.Action, decision.Matched
}

func (s *RemoteHandler) SetExitUpstreams(upstreams map[string]string) {
	out := make(map[string]string, len(upstreams))
	for id, raw := range upstreams {
		id = strings.TrimSpace(id)
		raw = strings.TrimSpace(raw)
		if id == "" || raw == "" || strings.EqualFold(raw, "local") {
			continue
		}
		out[id] = raw
	}
	s.cfgMu.Lock()
	s.exitUpstreams = out
	s.cfgMu.Unlock()
}

func (s *RemoteHandler) ExitUpstreams() map[string]string {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	if len(s.exitUpstreams) == 0 {
		return nil
	}
	out := make(map[string]string, len(s.exitUpstreams))
	for id, raw := range s.exitUpstreams {
		out[id] = raw
	}
	return out
}

func (s *RemoteHandler) SetUserLimiter(reg *userlimit.Registry) {
	s.limitMu.Lock()
	s.limits = reg
	s.limitMu.Unlock()
}

func (s *RemoteHandler) userLimiter() *userlimit.Registry {
	s.limitMu.RLock()
	reg := s.limits
	s.limitMu.RUnlock()
	return reg
}

func (s *RemoteHandler) touchUser(userID string) {
	if userID == "" {
		return
	}
	if reg := s.userLimiter(); reg != nil {
		reg.Touch(userID)
	}
}

func (s *RemoteHandler) waitUser(ctx context.Context, userID string, n int) bool {
	if userID == "" || n <= 0 {
		return true
	}
	reg := s.userLimiter()
	if reg == nil {
		return true
	}
	if err := reg.Wait(ctx, userID, n); err != nil {
		return false
	}
	return true
}

func (s *RemoteHandler) upstreamFor(exitNodeID string) string {
	exitNodeID = strings.TrimSpace(exitNodeID)
	if exitNodeID == "" || strings.EqualFold(exitNodeID, "local") {
		return ""
	}
	s.cfgMu.RLock()
	upstream := s.exitUpstreams[exitNodeID]
	s.cfgMu.RUnlock()
	return strings.TrimSpace(upstream)
}

func (s *RemoteHandler) sessionIdentity() (userID, exitNodeID string) {
	if s.mux == nil {
		return "", ""
	}
	if identity, ok := s.mux.(interface {
		SessionIdentity() (string, string)
	}); ok {
		return identity.SessionIdentity()
	}
	return "", ""
}

func (s *RemoteHandler) blockedByName(host string) bool {
	if host == "" {
		return false
	}
	s.cfgMu.RLock()
	filter := s.filter
	s.cfgMu.RUnlock()
	if filter == nil {
		return false
	}
	decision := filter.Decide(geofilter.Query{Host: host})
	return decision.Matched && decision.Action == geofilter.ActionBlock
}

func (s *RemoteHandler) shouldBlock(host string, ip net.IP) bool {
	s.cfgMu.RLock()
	filter := s.filter
	blockUnknown := s.blockUnknown
	s.cfgMu.RUnlock()
	if filter == nil {
		return false
	}
	decision := filter.Decide(geofilter.Query{
		Host: host,
		Addr: addrFromIP(ip),

		Default: geofilter.ActionBypass,
	})
	if decision.Matched {

		return decision.Action == geofilter.ActionBlock
	}
	return blockUnknown
}

func lookupHostIPs(ctx context.Context, host string) ([]net.IP, error) {
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	ips := make([]net.IP, 0, len(addrs))
	for _, addr := range addrs {
		if addr.IP == nil {
			continue
		}
		ips = append(ips, addr.IP)
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("no IP addresses for %s", host)
	}
	return ips, nil
}

func (s *RemoteHandler) resolveDestinationIPs(ctx context.Context, host string) ([]net.IP, error) {
	if ip := net.ParseIP(host); ip != nil {
		return []net.IP{ip}, nil
	}
	if ips, ok, err := s.dns.get(host); ok {
		return ips, err
	}
	lookup := s.lookupIP
	if lookup == nil {
		lookup = lookupHostIPs
	}
	rctx, cancel := context.WithTimeout(ctx, remoteResolveTimeout)
	defer cancel()
	ips, err := lookup(rctx, host)
	s.dns.put(host, ips, err)
	return ips, err
}

func (s *RemoteHandler) geoActive() bool {
	s.cfgMu.RLock()
	filter := s.filter
	blockUnknown := s.blockUnknown
	s.cfgMu.RUnlock()
	if filter == nil {
		return false
	}
	return blockUnknown || filter.Active()
}

func (s *RemoteHandler) blockedDestination(ctx context.Context, host string) (net.IP, bool) {
	if !s.geoActive() {
		return nil, false
	}

	if s.blockedByName(host) {
		return nil, true
	}
	ips, err := s.resolveDestinationIPs(ctx, host)
	if err != nil {
		s.logger.Warn("remote: resolve destination ", host, " for rule check: ", err)
		return nil, true
	}
	for _, ip := range ips {
		if s.shouldBlock(host, ip) {
			return ip, true
		}
	}
	return nil, false
}

func (s *RemoteHandler) blockedConnIP(conn net.Conn) net.IP {
	if conn == nil {
		return nil
	}
	addr := conn.RemoteAddr()
	if addr == nil {
		return nil
	}
	var ip net.IP
	switch a := addr.(type) {
	case *net.TCPAddr:
		ip = a.IP
	case *net.UDPAddr:
		ip = a.IP
	default:
		if host, _, err := net.SplitHostPort(addr.String()); err == nil {
			ip = net.ParseIP(host)
		}
	}
	if ip == nil || !s.shouldBlock("", ip) {
		return nil
	}
	return ip
}

func NewRemoteHandler(
	ctx context.Context,
	m multiplexing.StreamMultiplexer,
	logger logging.ContextLogger,
	chunkSize int,
	ipv4Only bool,
) *RemoteHandler {
	if chunkSize <= 0 {
		chunkSize = 32768
	}
	sctx, cancel := context.WithCancel(ctx)
	return &RemoteHandler{
		mux:       m,
		logger:    logger,
		chunkSize: chunkSize,
		ipv4Only:  ipv4Only,
		lookupIP:  lookupHostIPs,
		dns:       newDNSCache(),
		streams:   make(map[multiplexing.Stream]struct{}),
		ctx:       sctx,
		cancel:    cancel,
	}
}

func (s *RemoteHandler) Run() error {
	s.logger.Info("remote: waiting for incoming streams...")

	for {
		stream, err := s.mux.AcceptStream(s.ctx)
		if err != nil {
			if s.ctx.Err() != nil {
				return nil
			}
			return err
		}

		s.mu.Lock()
		s.streams[stream] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func(st multiplexing.Stream) {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.streams, st)
				s.mu.Unlock()
			}()
			s.handleStream(st)
		}(stream)
	}
}

func (s *RemoteHandler) Stop() {
	s.cancel()
	s.mu.Lock()
	streams := make([]multiplexing.Stream, 0, len(s.streams))
	for st := range s.streams {
		streams = append(streams, st)
	}
	s.mu.Unlock()

	for _, st := range streams {
		s.closeStream(st)
	}
	s.wg.Wait()
}

func (s *RemoteHandler) closeStream(stream multiplexing.Stream) {
	if err := stream.Close(); err != nil {
		s.logger.Debug("remote: close stream ", stream.ID(), ": ", err)
	}
}

func (s *RemoteHandler) handleProbe(stream multiplexing.Stream, probe string) {
	defer s.closeStream(stream)

	if probe != remoteProbeExit && probe != remoteProbeNet {
		s.logger.Warn("remote: ", stream.ID(), " unknown probe ", probe)
		return
	}

	userID, _ := s.sessionIdentity()
	s.touchUser(userID)

	s.probeMu.Lock()
	now := time.Now()
	if probe == remoteProbeNet {
		if !s.lastNetProbe.IsZero() && now.Sub(s.lastNetProbe) < remoteProbeNetMinSpacing {
			s.probeMu.Unlock()
			s.logger.Debug("remote: ", stream.ID(), " net probe rate limited")
			return
		}
		s.lastNetProbe = now
		s.probeMu.Unlock()
	} else {
		if !s.lastExitProbe.IsZero() && now.Sub(s.lastExitProbe) < remoteProbeMinSpacing {
			s.probeMu.Unlock()
			s.logger.Debug("remote: ", stream.ID(), " probe rate limited")
			return
		}
		s.lastExitProbe = now
		s.probeMu.Unlock()
	}

	if probe == remoteProbeNet {
		reply := s.probeInternet()
		if !s.waitUser(s.ctx, userID, len(reply)) {
			return
		}
		if _, err := stream.Write([]byte(reply)); err != nil {
			s.logger.Warn("remote: ", stream.ID(), " net probe write: ", err)
		}
		return
	}

	if !s.waitUser(s.ctx, userID, len(remoteProbeReply)) {
		return
	}
	if _, err := stream.Write([]byte(remoteProbeReply)); err != nil {
		s.logger.Warn("remote: ", stream.ID(), " probe write: ", err)
	}
}

func (s *RemoteHandler) probeInternet() string {
	target := strings.TrimSpace(remoteProbeNetTarget)
	if target == "" {
		return remoteProbeReply
	}
	ctx, cancel := context.WithTimeout(s.ctx, remoteProbeNetTimeout)
	defer cancel()
	conn, err := dialTCP(ctx, target, s.ipv4Only, "")
	if err != nil {
		return remoteProbeErrPrefix + err.Error() + "\n"
	}
	_ = conn.Close()
	return remoteProbeReply
}

func isLiteralIP(host string) bool {
	_, err := netip.ParseAddr(host)
	return err == nil
}

func (s *RemoteHandler) dialVia(ctx context.Context, host string, port int) (net.Conn, error) {
	return s.egressDialer().Dial(ctx, host, port)
}

func (s *RemoteHandler) dialSniffed(stream multiplexing.Stream, streamID, host string, port int) (string, []byte, net.Conn, error) {
	var (
		sniffed string
		replay  []byte
	)
	enabled, timeout, limit := s.sniffConfig()
	if enabled && isLiteralIP(host) && s.hasDomainRules() {
		sniffed, replay, _ = inspectDestination(stream, port, timeout, limit)
		if sniffed != "" && s.shouldBlock(sniffed, nil) {

			s.logger.Warn("remote: ", streamID, " blocked sniffed host ", sniffed, " for ", host)
			return sniffed, replay, nil, fmt.Errorf("%w: %s", egress.ErrBlocked, sniffed)
		}
	}

	conn, err := s.dialVia(s.ctx, host, port)
	if err != nil {
		return sniffed, replay, nil, err
	}

	if ip := remoteIP(conn); ip != nil && s.shouldBlock(sniffed, ip) {
		_ = conn.Close()
		s.logger.Warn("remote: ", streamID, " blocked connected IP ", ip, " for ", host)
		return sniffed, replay, nil, fmt.Errorf("%w: %s", egress.ErrBlocked, ip)
	}
	return sniffed, replay, conn, nil
}

func (s *RemoteHandler) hasDomainRules() bool {
	s.cfgMu.RLock()
	filter := s.filter
	s.cfgMu.RUnlock()
	return filter != nil && filter.HasDomainRules()
}

func remoteIP(conn net.Conn) net.IP {
	if conn == nil {
		return nil
	}
	addr := conn.RemoteAddr()
	if addr == nil {
		return nil
	}
	switch a := addr.(type) {
	case *net.TCPAddr:
		return a.IP
	case *net.UDPAddr:
		return a.IP
	}
	if host, _, err := net.SplitHostPort(addr.String()); err == nil {
		return net.ParseIP(host)
	}
	return nil
}

func (s *RemoteHandler) handleStream(stream multiplexing.Stream) {
	streamID := stream.ID()
	meta := stream.Metadata()

	if probe, _ := meta["probe"].(string); probe != "" {
		s.handleProbe(stream, probe)
		return
	}

	userID, exitNodeID := s.sessionIdentity()
	s.touchUser(userID)

	host, _ := meta["host"].(string)

	var port int
	switch v := meta["port"].(type) {
	case float64:
		port = int(v)
	case int:
		port = v
	case int64:
		port = int(v)
	}

	if host == "" || port == 0 {
		s.logger.Warn("remote: ", streamID, " invalid metadata")
		s.closeStream(stream)
		return
	}

	if blockedIP, blocked := s.blockedDestination(s.ctx, host); blocked {
		if blockedIP != nil {
			s.logger.Warn("remote: ", streamID, " blocked destination by GeoIP filter: ",
				host, " (", blockedIP, ")")
		} else {
			s.logger.Warn("remote: ", streamID, " blocked destination: GeoIP check failed for ", host)
		}
		s.closeStream(stream)
		return
	}

	if s.ipv4Only {
		if ip := net.ParseIP(host); ip != nil && ip.To4() == nil {
			s.logger.Warn("remote: ", streamID, " ipv6 destination rejected: ", host)
			s.closeStream(stream)
			return
		}
	}

	if isUDP, _ := meta["udp"].(bool); isUDP {
		upstream := s.upstreamFor(exitNodeID)
		if upstream != "" {
			s.logger.Info("remote udp: ", streamID, " exit=", exitNodeID, " via ", upstream)
		}
		s.handleUDPStream(stream, userID, host, port, upstream)
		return
	}

	target := net.JoinHostPort(host, strconv.Itoa(port))
	upstream := s.upstreamFor(exitNodeID)
	if upstream != "" {
		s.logger.Info("remote: ", streamID, " -> ", target, " exit=", exitNodeID, " via ", upstream)
	} else {
		s.logger.Info("remote: ", streamID, " -> ", target)
	}

	var (
		sniffedHost string
		replay      []byte
		conn        net.Conn
		err         error
	)
	if upstream != "" {
		conn, err = dialTCP(s.ctx, target, s.ipv4Only, upstream)
	} else {
		sniffedHost, replay, conn, err = s.dialSniffed(stream, streamID, host, port)
	}
	if err != nil {
		s.logger.Warn("remote: ", streamID, " connect failed: ", err)
		s.closeStream(stream)
		return
	}
	if sniffedHost != "" {
		s.logger.Debug("remote: ", streamID, " sniffed host ", sniffedHost, " for ", target)
	}

	if len(replay) > 0 {
		if _, werr := conn.Write(replay); werr != nil {
			s.logger.Warn("remote: ", streamID, " replay sniffed bytes: ", werr)
			_ = conn.Close()
			s.closeStream(stream)
			return
		}
		replay = nil
	}

	s.logger.Debug("remote: ", streamID, " connected")

	var closeOnce sync.Once
	cleanup := func() {
		closeOnce.Do(func() {
			if err := conn.Close(); err != nil {
				s.logger.Debug("remote: ", streamID, " close conn: ", err)
			}
			if err := stream.Close(); err != nil {
				s.logger.Debug("remote: ", streamID, " close stream: ", err)
			}
		})
	}
	defer func() {
		cleanup()
		s.logger.Debug("remote: ", streamID, " closed")
	}()

	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-s.ctx.Done():
			cleanup()
		case <-stopWatch:
		}
	}()
	defer func() {
		close(stopWatch)
		<-watchDone
	}()

	done := make(chan struct{}, 2)

	go func() {
		defer func() { done <- struct{}{} }()
		buf, put := getCopyBuf(s.chunkSize)
		defer put()
		for {
			n, err := conn.Read(buf)
			if n > 0 {
				s.touchUser(userID)
				if !s.waitUser(s.ctx, userID, n) {
					return
				}
				if _, werr := stream.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()

	go func() {
		defer func() { done <- struct{}{} }()
		buf, put := getCopyBuf(s.chunkSize)
		defer put()
		for {
			n, err := stream.Read(buf)
			if n > 0 {
				s.touchUser(userID)
				if !s.waitUser(s.ctx, userID, n) {
					return
				}
				if _, werr := conn.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()

	<-done
	cleanup()
	<-done
}

func (s *RemoteHandler) handleUDPStream(stream multiplexing.Stream, userID, host string, port int, upstream string) {
	streamID := stream.ID()

	target := net.JoinHostPort(host, strconv.Itoa(port))

	flowCtx, flowCancel := context.WithCancel(s.ctx)
	defer flowCancel()

	conn, err := dialUDP(flowCtx, target, upstream)
	if err != nil {
		s.logger.Warn("remote udp: ", streamID, " dial ", target, ": ", err)
		s.closeStream(stream)
		return
	}
	if upstream == "" {
		if blockedIP := s.blockedConnIP(conn); blockedIP != nil {
			s.logger.Warn("remote udp: ", streamID, " blocked connected IP by GeoIP filter: ",
				blockedIP, " (", target, ")")
			_ = conn.Close()
			s.closeStream(stream)
			return
		}
	}

	s.logger.Debug("remote udp: ", streamID, " -> ", target)

	_ = conn.SetReadDeadline(time.Now().Add(udpIdleTimeout))

	var closeOnce sync.Once
	cleanup := func() {
		closeOnce.Do(func() {
			flowCancel()
			if err := conn.Close(); err != nil {
				s.logger.Debug("remote udp: ", streamID, " close conn: ", err)
			}
			if err := stream.Close(); err != nil {
				s.logger.Debug("remote udp: ", streamID, " close stream: ", err)
			}
		})
	}
	defer func() {
		cleanup()
		s.logger.Debug("remote udp: ", streamID, " closed")
	}()

	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-flowCtx.Done():
			cleanup()
		case <-stopWatch:
		}
	}()
	defer func() {
		close(stopWatch)
		<-watchDone
	}()

	done := make(chan struct{}, 2)

	go func() {
		defer func() { done <- struct{}{} }()
		hdr := make([]byte, 2)
		buf := make([]byte, 65535)
		for {
			if _, err := io.ReadFull(stream, hdr); err != nil {
				return
			}
			n := int(binary.BigEndian.Uint16(hdr))
			if n == 0 {
				continue
			}
			if n > len(buf) {
				return
			}
			if _, err := io.ReadFull(stream, buf[:n]); err != nil {
				return
			}
			s.touchUser(userID)
			if !s.waitUser(flowCtx, userID, n) {
				return
			}
			_ = conn.SetWriteDeadline(time.Now().Add(udpWriteTimeout))
			if _, err := conn.Write(buf[:n]); err != nil {
				return
			}

			_ = conn.SetReadDeadline(time.Now().Add(udpIdleTimeout))
		}
	}()

	go func() {
		defer func() { done <- struct{}{} }()
		buf := make([]byte, 65535)
		out := make([]byte, 2+65535)
		for {
			n, err := conn.Read(buf)
			if err != nil {
				if errors.Is(err, os.ErrDeadlineExceeded) {
					s.logger.Debug("remote udp: ", streamID, " idle for ", udpIdleTimeout, ", closing the flow")
				}
				return
			}
			if n == 0 {
				continue
			}
			s.touchUser(userID)
			if !s.waitUser(flowCtx, userID, 2+n) {
				return
			}
			binary.BigEndian.PutUint16(out[:2], uint16(n))
			copy(out[2:], buf[:n])
			if _, err := stream.Write(out[:2+n]); err != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(udpIdleTimeout))
		}
	}()

	<-done
	cleanup()
	<-done
}
