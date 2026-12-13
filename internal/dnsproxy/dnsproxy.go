package dnsproxy

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/dns/dnsmessage"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/netdial"
)

const (
	defaultDoHHost = "dns.google"

	dohPath = "/dns-query"

	dohTimeout     = 8 * time.Second
	directTimeout  = 5 * time.Second
	defaultTTL     = 60 * time.Second
	minCacheTTL    = 30 * time.Second
	maxCacheTTL    = time.Hour
	cacheMaxHosts  = 4096
	sinkholeV4     = "0.0.0.0"
	sinkholeV6     = "::"
	answerByteSize = 512
)

var ErrNoUpstream = errors.New("dnsproxy: no upstream resolver")

type Handler struct {
	mu       sync.RWMutex
	filter   *geofilter.Filter
	mux      multiplexing.StreamMultiplexer
	upstream []string
	dohHost  string
	dohPath  string
	client   *http.Client

	dohBootstrapHost string
	dohBootstrap     []string

	directFn func(ctx context.Context, host string, wantV6 bool) (netip.Addr, error)

	cache *cache
}

var defaultDoHBootstrap = []string{
	"1.1.1.1",
	"1.0.0.1",
	"8.8.8.8",
	"8.8.4.4",
}

func New() *Handler {
	h := &Handler{
		upstream:         []string{"1.1.1.1:53", "8.8.8.8:53"},
		dohHost:          defaultDoHHost,
		dohPath:          dohPath,
		dohBootstrapHost: defaultDoHHost,
		dohBootstrap:     append([]string(nil), defaultDoHBootstrap...),
		cache:            newCache(),
	}
	return h
}

func (h *Handler) SetDoHBootstrap(addrs []string) {
	cleaned := make([]string, 0, len(addrs))
	for _, a := range addrs {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if host, _, err := net.SplitHostPort(a); err == nil {
			a = host
		}
		if net.ParseIP(a) == nil {
			continue
		}
		cleaned = append(cleaned, a)
	}
	h.mu.Lock()
	h.dohBootstrapHost = h.dohHost
	h.dohBootstrap = cleaned
	h.mu.Unlock()
}

func (h *Handler) dohAddressFor(host string) string {
	if net.ParseIP(host) != nil {
		return host
	}
	h.mu.RLock()
	hostName := h.dohBootstrapHost
	bootstrap := append([]string(nil), h.dohBootstrap...)
	h.mu.RUnlock()
	if host != hostName || len(bootstrap) == 0 {
		return host
	}
	return bootstrap[0]
}

func (h *Handler) SetFilter(f *geofilter.Filter) {
	h.mu.Lock()
	h.filter = f
	h.mu.Unlock()
}

func (h *Handler) SetMux(m multiplexing.StreamMultiplexer) {
	h.mu.Lock()
	h.mux = m
	h.mu.Unlock()
}

func (h *Handler) SetUpstreams(servers []string) {
	cleaned := make([]string, 0, len(servers))
	for _, s := range servers {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(s); err != nil {
			s = net.JoinHostPort(s, "53")
		}
		cleaned = append(cleaned, s)
	}
	if len(cleaned) == 0 {
		return
	}
	h.mu.Lock()
	h.upstream = cleaned
	h.mu.Unlock()
}

func (h *Handler) SetDoH(host, path string) {
	h.mu.Lock()
	if host = strings.TrimSpace(host); host != "" && host != h.dohHost {
		h.dohHost = host

		h.dohBootstrapHost = host
		h.dohBootstrap = nil
	}
	if path = strings.TrimSpace(path); path != "" {
		h.dohPath = path
	}
	h.mu.Unlock()
}

func (h *Handler) SetHTTPClient(client *http.Client) {
	h.mu.Lock()
	h.client = client
	h.mu.Unlock()
}

func (h *Handler) SetDirectLookup(fn func(ctx context.Context, host string, wantV6 bool) (netip.Addr, error)) {
	h.mu.Lock()
	h.directFn = fn
	h.mu.Unlock()
}

func (h *Handler) LookupName(addr netip.Addr) (string, bool) {
	if h == nil {
		return "", false
	}
	return h.cache.nameFor(addr)
}

func (h *Handler) ResolveHost(host string) ([]netip.Addr, bool) {
	if h == nil {
		return nil, false
	}
	return h.cache.addrsFor(host)
}

func (h *Handler) InterceptDNS(ctx context.Context, payload []byte) ([]byte, bool) {
	if h == nil || len(payload) < 12 {
		return nil, false
	}
	var p dnsmessage.Parser
	header, err := p.Start(payload)
	if err != nil {
		return nil, false
	}

	if header.Response || header.OpCode != dnsmessage.OpCode(0) {
		return nil, false
	}
	question, err := p.Question()
	if err != nil {
		return nil, false
	}
	name := question.Name.String()
	host := strings.TrimSuffix(strings.ToLower(name), ".")

	switch h.classify(host) {
	case geofilter.ActionBlock:
		return h.blockedAnswer(header, question, host), true
	case geofilter.ActionBypass:
		reply, err := h.resolve(ctx, header, host, question, false)
		if err != nil {
			return h.servfail(header, question), true
		}
		return reply, true
	default:
		reply, err := h.resolve(ctx, header, host, question, true)
		if err != nil {

			if fallback, ferr := h.resolve(ctx, header, host, question, false); ferr == nil {
				return fallback, true
			}
			return h.servfail(header, question), true
		}
		return reply, true
	}
}

func (h *Handler) classify(host string) geofilter.Action {
	h.mu.RLock()
	filter := h.filter
	h.mu.RUnlock()
	if filter == nil {
		return geofilter.ActionProxy
	}
	decision := filter.Decide(geofilter.Query{Host: host})
	if !decision.Matched {
		return geofilter.ActionProxy
	}
	return decision.Action
}

func (h *Handler) blockedAnswer(header dnsmessage.Header, q dnsmessage.Question, host string) []byte {

	h.cache.putName(host)

	switch q.Type {
	case dnsmessage.TypeA:
		return buildAnswer(header, q, dnsmessage.TypeA, mustRawAddr(sinkholeV4), 1)
	case dnsmessage.TypeAAAA:
		return buildAnswer(header, q, dnsmessage.TypeAAAA, mustRawAddr(sinkholeV6), 1)
	}

	return buildRCode(header, q, dnsmessage.RCodeNameError)
}

func (h *Handler) servfail(header dnsmessage.Header, q dnsmessage.Question) []byte {
	return buildRCode(header, q, dnsmessage.RCodeServerFailure)
}

func (h *Handler) resolve(ctx context.Context, header dnsmessage.Header, host string, q dnsmessage.Question, viaTunnel bool) ([]byte, error) {

	if addrs, ok := h.cache.addrsFor(host); ok && len(addrs) > 0 {
		if reply := h.answerFromCache(header, host, q, addrs); reply != nil {
			return reply, nil
		}
	}

	var (
		addr netip.Addr
		err  error
	)
	if q.Type == dnsmessage.TypeA || q.Type == dnsmessage.TypeAAAA {
		addr, err = h.lookupOne(ctx, host, q.Type == dnsmessage.TypeAAAA, viaTunnel)
		if err != nil {
			return nil, err
		}
		h.cache.put(host, addr, defaultTTL)
		return buildAnswer(answerHeader(header), q, q.Type, addr.AsSlice(), uint32(defaultTTL.Seconds())), nil
	}

	reply, err := h.forward(ctx, header, host, q, viaTunnel)
	if err != nil {
		return nil, err
	}
	return reply, nil
}

func (h *Handler) answerFromCache(header dnsmessage.Header, host string, q dnsmessage.Question, addrs []netip.Addr) []byte {
	for _, addr := range addrs {
		switch q.Type {
		case dnsmessage.TypeA:
			if !addr.Is4() {
				continue
			}
		case dnsmessage.TypeAAAA:
			if !addr.Is6() {
				continue
			}
		default:
			return nil
		}
		return buildAnswer(answerHeader(header), q, q.Type, addr.AsSlice(), uint32(defaultTTL.Seconds()))
	}
	return nil
}

func (h *Handler) lookupOne(ctx context.Context, host string, wantV6 bool, viaTunnel bool) (netip.Addr, error) {
	if viaTunnel {
		addrs, err := h.lookupDoH(ctx, host, wantV6)
		if err == nil && len(addrs) > 0 {
			return addrs[0], nil
		}

	}
	return h.lookupDirect(ctx, host, wantV6)
}

func (h *Handler) lookupDirect(ctx context.Context, host string, wantV6 bool) (netip.Addr, error) {
	h.mu.RLock()
	fn := h.directFn
	upstream := append([]string(nil), h.upstream...)
	h.mu.RUnlock()
	if fn != nil {
		return fn(ctx, host, wantV6)
	}

	var lastErr error
	for _, server := range upstream {
		addr, err := exchange(ctx, server, host, wantV6)
		if err == nil {
			return addr, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = ErrNoUpstream
	}
	return netip.Addr{}, lastErr
}

func (h *Handler) forward(ctx context.Context, header dnsmessage.Header, host string, q dnsmessage.Question, viaTunnel bool) ([]byte, error) {
	payload, err := buildQueryWithID(host, q, header.ID)
	if err != nil {
		return nil, err
	}
	if viaTunnel {
		if reply, derr := h.doh(ctx, payload); derr == nil {
			return withTransactionID(reply, header.ID), nil
		}
	}
	h.mu.RLock()
	upstream := append([]string(nil), h.upstream...)
	h.mu.RUnlock()
	var lastErr error
	for _, server := range upstream {
		reply, err := exchangeRaw(ctx, server, payload)
		if err == nil {
			return withTransactionID(reply, header.ID), nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = ErrNoUpstream
	}
	return nil, lastErr
}

func withTransactionID(reply []byte, id uint16) []byte {
	if len(reply) < 12 {
		return reply
	}
	out := append([]byte(nil), reply...)
	binary.BigEndian.PutUint16(out[0:2], id)
	return out
}

func exchange(ctx context.Context, server, host string, wantV6 bool) (netip.Addr, error) {
	qtype := dnsmessage.TypeA
	if wantV6 {
		qtype = dnsmessage.TypeAAAA
	}
	payload, err := buildQueryType(host, qtype)
	if err != nil {
		return netip.Addr{}, err
	}
	reply, err := exchangeRaw(ctx, server, payload)
	if err != nil {
		return netip.Addr{}, err
	}
	return parseFirstAddr(reply, qtype)
}

func exchangeRaw(ctx context.Context, server string, payload []byte) ([]byte, error) {
	dctx, cancel := context.WithTimeout(ctx, directTimeout)
	defer cancel()

	conn, err := netdial.ListenPacket(dctx, "udp", "")
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	addr, err := net.ResolveUDPAddr("udp", server)
	if err != nil {
		return nil, err
	}
	if deadline, ok := dctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if _, err := conn.WriteTo(payload, addr); err != nil {
		return nil, err
	}
	buf := make([]byte, 4096)
	n, _, err := conn.ReadFrom(buf)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), buf[:n]...), nil
}

func (h *Handler) lookupDoH(ctx context.Context, host string, wantV6 bool) ([]netip.Addr, error) {
	qtype := dnsmessage.TypeA
	if wantV6 {
		qtype = dnsmessage.TypeAAAA
	}
	payload, err := buildQueryType(host, qtype)
	if err != nil {
		return nil, err
	}
	reply, err := h.doh(ctx, payload)
	if err != nil {
		return nil, err
	}
	addr, err := parseFirstAddr(reply, qtype)
	if err != nil {
		return nil, err
	}
	return []netip.Addr{addr}, nil
}

func (h *Handler) doh(ctx context.Context, payload []byte) ([]byte, error) {
	h.mu.RLock()
	client := h.client
	dohHost := h.dohHost
	dohPath := h.dohPath
	mux := h.mux
	h.mu.RUnlock()

	if client == nil {
		client = h.doHClient(dohHost, mux)
	}
	endpoint := "https://" + dohHost + dohPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(string(payload)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/dns-message")
	req.Header.Set("Accept", "application/dns-message")

	dctx, cancel := context.WithTimeout(ctx, dohTimeout)
	defer cancel()
	resp, err := client.Do(req.WithContext(dctx))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("dnsproxy: doh status %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return nil, err
	}
	if len(body) == 0 {
		return nil, errors.New("dnsproxy: empty doh answer")
	}
	return body, nil
}

func (h *Handler) doHClient(dohHost string, mux multiplexing.StreamMultiplexer) *http.Client {
	var transport *http.Transport
	transport = &http.Transport{
		ForceAttemptHTTP2:   false,
		MaxIdleConns:        4,
		IdleConnTimeout:     30 * time.Second,
		TLSHandshakeTimeout: dohTimeout,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, portStr, err := net.SplitHostPort(addr)
			if err != nil {
				host, portStr = addr, "443"
			}
			if portStr == "" {
				portStr = "443"
			}
			if mux == nil {
				return nil, errors.New("dnsproxy: tunnel is not ready")
			}
			port := 443
			if _, err := fmt.Sscanf(portStr, "%d", &port); err != nil {
				port = 443
			}

			stream, err := mux.OpenStream(ctx, map[string]any{
				"host": h.dohAddressFor(host),
				"port": port,
				"via":  "doh",
			})
			if err != nil {
				return nil, err
			}
			return stream, nil
		},
		DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := transport.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			tlsConn := tls.Client(conn, &tls.Config{
				ServerName: dohHost,
				MinVersion: tls.VersionTLS12,
			})
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				_ = conn.Close()
				return nil, err
			}
			return tlsConn, nil
		},
	}
	return &http.Client{Transport: transport, Timeout: dohTimeout}
}

func defaultHeader() dnsmessage.Header {
	return dnsmessage.Header{Response: true, Authoritative: false, RecursionAvailable: true}
}

func answerHeader(request dnsmessage.Header) dnsmessage.Header {
	header := defaultHeader()
	header.ID = request.ID
	header.RecursionDesired = request.RecursionDesired
	header.CheckingDisabled = request.CheckingDisabled
	return header
}

func buildAnswer(header dnsmessage.Header, q dnsmessage.Question, rtype dnsmessage.Type, raw []byte, ttl uint32) []byte {
	builder := dnsmessage.NewBuilder(make([]byte, 0, answerByteSize), header)
	builder.EnableCompression()
	_ = builder.StartQuestions()
	_ = builder.Question(q)
	_ = builder.StartAnswers()
	switch rtype {
	case dnsmessage.TypeA:
		var addr [4]byte
		copy(addr[:], raw)
		_ = builder.AResource(
			dnsmessage.ResourceHeader{Name: q.Name, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET, TTL: ttl},
			dnsmessage.AResource{A: addr},
		)
	case dnsmessage.TypeAAAA:
		var addr [16]byte
		copy(addr[:], raw)
		_ = builder.AAAAResource(
			dnsmessage.ResourceHeader{Name: q.Name, Type: dnsmessage.TypeAAAA, Class: dnsmessage.ClassINET, TTL: ttl},
			dnsmessage.AAAAResource{AAAA: addr},
		)
	}
	msg, err := builder.Finish()
	if err != nil {
		return nil
	}
	return msg
}

func buildRCode(header dnsmessage.Header, q dnsmessage.Question, code dnsmessage.RCode) []byte {
	h := header
	h.RCode = code
	builder := dnsmessage.NewBuilder(make([]byte, 0, answerByteSize), h)
	builder.EnableCompression()
	_ = builder.StartQuestions()
	_ = builder.Question(q)
	msg, err := builder.Finish()
	if err != nil {
		return nil
	}
	return msg
}

func buildQuery(host string, q dnsmessage.Question) ([]byte, error) {
	return buildQueryWithID(host, q, 0)
}

func buildQueryType(host string, qtype dnsmessage.Type) ([]byte, error) {
	return buildQueryWithID(host, dnsmessage.Question{Type: qtype}, 0)
}

func buildQueryWithID(host string, q dnsmessage.Question, id uint16) ([]byte, error) {
	name, err := dnsmessage.NewName(host + ".")
	if err != nil {
		return nil, err
	}
	builder := dnsmessage.NewBuilder(make([]byte, 0, answerByteSize), dnsmessage.Header{ID: id, RecursionDesired: true})
	builder.EnableCompression()
	if err := builder.StartQuestions(); err != nil {
		return nil, err
	}
	if err := builder.Question(dnsmessage.Question{Name: name, Type: q.Type, Class: dnsmessage.ClassINET}); err != nil {
		return nil, err
	}
	return builder.Finish()
}

func parseFirstAddr(reply []byte, qtype dnsmessage.Type) (netip.Addr, error) {
	var p dnsmessage.Parser
	header, err := p.Start(reply)
	if err != nil {
		return netip.Addr{}, err
	}
	if header.RCode != dnsmessage.RCodeSuccess {
		return netip.Addr{}, fmt.Errorf("dnsproxy: answer rcode %s", header.RCode)
	}
	if _, err := p.AllQuestions(); err != nil {
		return netip.Addr{}, err
	}
	for {
		rh, err := p.AnswerHeader()
		if errors.Is(err, dnsmessage.ErrSectionDone) {
			break
		}
		if err != nil {
			return netip.Addr{}, err
		}
		switch rh.Type {
		case dnsmessage.TypeA:
			body, err := p.AResource()
			if err != nil {
				return netip.Addr{}, err
			}
			if qtype == dnsmessage.TypeA {
				return netip.AddrFrom4(body.A), nil
			}
		case dnsmessage.TypeAAAA:
			body, err := p.AAAAResource()
			if err != nil {
				return netip.Addr{}, err
			}
			if qtype == dnsmessage.TypeAAAA {
				return netip.AddrFrom16(body.AAAA), nil
			}
		default:
			if err := p.SkipAnswer(); err != nil {
				return netip.Addr{}, err
			}
		}
	}
	return netip.Addr{}, errors.New("dnsproxy: no address in answer")
}

func mustRawAddr(text string) []byte {
	addr := netip.MustParseAddr(text)
	return addr.AsSlice()
}
