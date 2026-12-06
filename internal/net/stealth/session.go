package stealth

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"

	"github.com/gorilla/websocket"
	utls "github.com/refraction-networking/utls"

	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

type Screen struct {
	Width  int
	Height int
}

type BrowserMeta struct {
	UserAgent       string
	Browser         string
	Version         string
	Platform        string
	SecCHUA         string
	SecCHUAMobile   string
	SecCHUAPlatform string
	Screen          Screen
	HWConcurrency   int
}

type SessionConfig struct {
	Profile        utlsdial.Profile
	Fingerprint    *utlsdial.Fingerprint
	AcceptLanguage string

	Screen *Screen
}

type HTTPTransportOptions struct{ HTTP1Only bool }

type HTTPClientOptions struct {
	Timeout       time.Duration
	Jar           http.CookieJar
	HTTP1Only     bool
	CheckRedirect func(*http.Request, []*http.Request) error
}

type WSOptions struct {
	HandshakeTimeout  time.Duration
	EnableCompression bool
	Subprotocols      []string
}

type SDKTransportOptions struct {
	SuppressHeaders    []string
	UserAgent          string
	DisableCompression bool

	SuppressUserAgentSubstrings []string
}

type Session struct {
	fingerprint    utlsdial.Fingerprint
	meta           BrowserMeta
	acceptLanguage string
}

func NewSession(cfg SessionConfig) *Session {
	var fp utlsdial.Fingerprint
	if cfg.Fingerprint != nil {
		fp = cloneFingerprint(*cfg.Fingerprint)
	} else {
		fp = utlsdial.Resolve(cfg.Profile)
	}
	if fp.Hello == (utls.ClientHelloID{}) {
		fp = utlsdial.Resolve(fp.Profile)
	}
	language := strings.TrimSpace(cfg.AcceptLanguage)
	if language == "" {
		language = defaultAcceptLanguage(fp.Profile)
	}
	meta := browserMeta(fp)
	if cfg.Screen != nil && cfg.Screen.Width > 0 && cfg.Screen.Height > 0 {
		meta.Screen = *cfg.Screen
	}
	return &Session{fingerprint: fp, meta: meta, acceptLanguage: language}
}

func cloneFingerprint(fp utlsdial.Fingerprint) utlsdial.Fingerprint {
	fp.ALPN = append([]string(nil), fp.ALPN...)
	return fp
}

func (s *Session) Fingerprint() utlsdial.Fingerprint {
	if s == nil {
		return utlsdial.Resolve(utlsdial.DefaultProfile)
	}
	return cloneFingerprint(s.fingerprint)
}

func (s *Session) Meta() BrowserMeta {
	if s == nil {
		return browserMeta(utlsdial.Resolve(utlsdial.DefaultProfile))
	}
	return s.meta
}

func (s *Session) AcceptLanguage() string {
	if s == nil {
		return defaultAcceptLanguage(utlsdial.DefaultProfile)
	}
	return s.acceptLanguage
}

func browserMeta(fp utlsdial.Fingerprint) BrowserMeta {
	ua := fp.UA
	if ua == "" {
		ua = utlsdial.Resolve(fp.Profile).UA
	}
	version := strings.TrimSpace(fp.Hello.Version)
	if version == "" || version == "0" {
		version = "133"
	}
	meta := BrowserMeta{UserAgent: ua, Version: version, HWConcurrency: pickInt([]int{4, 8, 12, 16})}
	switch fp.Profile {
	case utlsdial.ProfileFirefox:
		meta.Browser, meta.Platform, meta.Screen = "Firefox", "Windows", Screen{Width: 1920, Height: 1080}
	case utlsdial.ProfileSafari:
		meta.Browser, meta.Platform, meta.Screen = "Safari", "macOS", Screen{Width: 1920, Height: 1080}
	case utlsdial.ProfileIOS:
		meta.Browser, meta.Platform, meta.SecCHUAMobile = "Safari", "iOS", "?1"
		meta.HWConcurrency = pickInt([]int{4, 6})
		meta.Screen = pickScreen(mobileScreens)
	case utlsdial.ProfileEdge:
		meta.Browser, meta.Platform, meta.Screen = "Edge", "Windows", Screen{Width: 1920, Height: 1080}
		meta.SecCHUA = fmt.Sprintf(`"Not_A Brand";v="99", "Chromium";v="%s", "Microsoft Edge";v="%s"`, major(version), major(version))
		meta.SecCHUAPlatform = `"Windows"`
	default:
		meta.Browser, meta.Platform, meta.Screen = "Chrome", "Windows", Screen{Width: 1920, Height: 1080}
		meta.SecCHUA = fmt.Sprintf(`"Not_A Brand";v="99", "Google Chrome";v="%s", "Chromium";v="%s"`, major(version), major(version))
		meta.SecCHUAPlatform = `"Windows"`
	}
	if meta.SecCHUAMobile == "" {
		meta.SecCHUAMobile = "?0"
	}
	return meta
}

var versionMajorRE = regexp.MustCompile(`^[0-9]+`)

func major(version string) string {
	if value := versionMajorRE.FindString(version); value != "" {
		return value
	}
	return "133"
}

var (
	desktopScreens = []Screen{{1920, 1080}}
	macScreens     = []Screen{{1920, 1080}}
	mobileScreens  = []Screen{{375, 812}, {390, 844}, {393, 852}, {402, 874}}
)

func pickScreen(values []Screen) Screen {
	if len(values) == 0 {
		return Screen{Width: 1366, Height: 768}
	}
	return values[randomIndex(len(values))]
}

func pickInt(values []int) int {
	if len(values) == 0 {
		return 8
	}
	return values[randomIndex(len(values))]
}

func randomIndex(n int) int {
	if n <= 1 {
		return 0
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return int(time.Now().UnixNano() % int64(n))
	}
	return int(binary.BigEndian.Uint64(b[:]) % uint64(n))
}

func defaultAcceptLanguage(_ utlsdial.Profile) string { return "en-US,en;q=0.9" }

func (s *Session) HTTPTransport(opts HTTPTransportOptions) http.RoundTripper {
	if s == nil {
		s = NewSession(SessionConfig{})
	}
	var tr *http.Transport
	if opts.HTTP1Only {
		tr = utlsdial.NewHTTP1TransportFP(s.Fingerprint())
		tr.DisableKeepAlives = true
		baseDialTLS := tr.DialTLSContext
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := baseDialTLS(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &orderedHandshakeConn{Conn: conn}, nil
		}
	} else {
		tr = utlsdial.NewHTTPTransportFP(s.Fingerprint())
		tr.HTTP2 = &http.HTTP2Config{
			MaxReadFrameSize:              16 << 10,
			MaxReceiveBufferPerConnection: (2 << 20) - 1,
			MaxReceiveBufferPerStream:     (2 << 20) - 1,
			MaxEncoderHeaderTableSize:     64 << 10,
			MaxDecoderHeaderTableSize:     64 << 10,
		}
	}

	tr.Proxy = nil
	if opts.HTTP1Only {
		baseDialTLS := tr.DialTLSContext
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := baseDialTLS(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &orderedHandshakeConn{Conn: conn}, nil
		}
	}
	return &browserHeadersTransport{session: s, base: tr}
}

func (s *Session) HTTPClient(opts HTTPClientOptions) *http.Client {
	if s == nil {
		s = NewSession(SessionConfig{})
	}
	client := &http.Client{Transport: s.HTTPTransport(HTTPTransportOptions{HTTP1Only: opts.HTTP1Only}), Timeout: opts.Timeout, Jar: opts.Jar}
	if opts.CheckRedirect != nil {
		client.CheckRedirect = opts.CheckRedirect
	} else {
		client.CheckRedirect = s.CheckRedirect
	}
	return client
}

func (s *Session) WSDialer(opts WSOptions) *websocket.Dialer {
	if s == nil {
		s = NewSession(SessionConfig{})
	}
	d := utlsdial.NewWebSocketDialerFP(s.Fingerprint())
	if opts.HandshakeTimeout > 0 {
		d.HandshakeTimeout = opts.HandshakeTimeout
	}
	d.EnableCompression = opts.EnableCompression
	d.Subprotocols = append([]string(nil), opts.Subprotocols...)
	d.Proxy = nil
	d.NetDialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := utlsdial.DialContextFP(ctx, network, addr, utlsdial.HostFromAddr(addr), utlsdial.WebSocketALPN, s.Fingerprint())
		if err != nil {
			return nil, err
		}
		return &orderedHandshakeConn{Conn: conn}, nil
	}
	return d
}

func (s *Session) DialWebSocket(ctx context.Context, rawURL string, extra http.Header, opts WSOptions) (*websocket.Conn, *http.Response, error) {
	if s == nil {
		s = NewSession(SessionConfig{})
	}
	return s.WSDialer(opts).DialContext(ctx, rawURL, s.WSHeaders(rawURL, extra))
}

func (s *Session) SDKTransport(base http.RoundTripper, opts SDKTransportOptions) http.RoundTripper {
	if s == nil {
		s = NewSession(SessionConfig{})
	}
	if base == nil {
		base = s.HTTPTransport(HTTPTransportOptions{HTTP1Only: true})
	}
	if opts.DisableCompression {
		if browser, ok := base.(*browserHeadersTransport); ok {
			if tr, ok := browser.base.(*http.Transport); ok {
				tr.DisableCompression = true
			}
		} else if tr, ok := base.(*http.Transport); ok {
			tr.DisableCompression = true
		}
	}
	blocked := map[string]struct{}{}
	for _, name := range append([]string{"X-Powered-By", "X-Go-Version", "X-SDK-Version"}, opts.SuppressHeaders...) {
		blocked[http.CanonicalHeaderKey(strings.TrimSpace(name))] = struct{}{}
	}
	suppressedUA := append([]string{"go-http-client"}, opts.SuppressUserAgentSubstrings...)
	return &sdkRoundTripper{base: base, roundTrip: func(req *http.Request) (*http.Response, error) {
		clone := req.Clone(req.Context())
		clone.Header = req.Header.Clone()
		originalUA := strings.TrimSpace(clone.Header.Get("User-Agent"))
		if err := s.ApplyHeaders(clone, requestKind(clone)); err != nil {
			return nil, err
		}
		if ua := strings.TrimSpace(opts.UserAgent); ua != "" {
			clone.Header.Set("User-Agent", ua)
		} else if originalUA != "" && !containsAnyFold(originalUA, suppressedUA) {
			clone.Header.Set("User-Agent", originalUA)
		}
		if opts.DisableCompression {

			clone.Header.Set("Accept-Encoding", "identity")
		}
		for name := range blocked {
			clone.Header.Del(name)
		}
		return base.RoundTrip(clone)
	}}
}

func containsAnyFold(value string, needles []string) bool {
	lower := strings.ToLower(value)
	for _, needle := range needles {
		if needle = strings.ToLower(strings.TrimSpace(needle)); needle == "" {
			continue
		}
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

type sdkRoundTripper struct {
	base      http.RoundTripper
	roundTrip func(*http.Request) (*http.Response, error)
}

func (t *sdkRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.roundTrip(req)
}
func (t *sdkRoundTripper) CloseIdleConnections() {
	if c, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
		return
	}
	if browser, ok := t.base.(*browserHeadersTransport); ok {
		if c, ok := browser.base.(interface{ CloseIdleConnections() }); ok {
			c.CloseIdleConnections()
		}
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type browserHeadersTransport struct {
	session *Session
	base    http.RoundTripper
}

func (t *browserHeadersTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header = req.Header.Clone()
	if err := t.session.ApplyHeaders(clone, requestKind(clone)); err != nil {
		return nil, err
	}
	resp, err := t.base.RoundTrip(clone)
	if err != nil {
		return nil, err
	}
	resp.Body, err = decodeResponseBody(resp)
	if err != nil {
		_ = resp.Body.Close()
		return nil, err
	}
	return resp, nil
}

func decodeResponseBody(resp *http.Response) (io.ReadCloser, error) {
	if resp == nil || resp.Body == nil {
		return http.NoBody, nil
	}
	encoding := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	if encoding == "" || encoding == "identity" {
		return resp.Body, nil
	}
	var decoded io.ReadCloser
	switch encoding {
	case "gzip":
		reader, err := gzip.NewReader(resp.Body)
		if err != nil {
			return nil, err
		}
		decoded = reader
	case "br":
		decoded = io.NopCloser(brotli.NewReader(resp.Body))
	case "zstd":
		reader, err := zstd.NewReader(resp.Body)
		if err != nil {
			return nil, err
		}
		decoded = reader.IOReadCloser()
	case "deflate":
		reader, err := zlib.NewReader(resp.Body)
		if err == nil {
			decoded = reader
		} else {
			decoded = flate.NewReader(resp.Body)
		}
	default:
		return resp.Body, nil
	}
	resp.Header.Del("Content-Encoding")
	resp.Header.Del("Content-Length")
	resp.ContentLength = -1
	resp.Uncompressed = true
	return &joinedReadCloser{Reader: decoded, closers: []io.Closer{decoded, resp.Body}}, nil
}

type joinedReadCloser struct {
	io.Reader
	closers []io.Closer
}

func (r *joinedReadCloser) Close() error {
	var first error
	for _, closer := range r.closers {
		if err := closer.Close(); first == nil {
			first = err
		}
	}
	return first
}

func requestKind(req *http.Request) RequestKind {
	if req != nil && (req.Method == http.MethodGet || req.Method == http.MethodHead) && (req.URL == nil || req.URL.Path == "/" || strings.HasSuffix(req.URL.Path, ".html")) {
		return NavDocument
	}
	return NavFetch
}

type orderedHandshakeConn struct {
	net.Conn
	mu      sync.Mutex
	buffer  []byte
	written bool
}

func (c *orderedHandshakeConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.written {
		return c.Conn.Write(p)
	}
	c.buffer = append(c.buffer, p...)
	if len(c.buffer) > 64<<10 {
		c.written = true
		_, err := c.Conn.Write(c.buffer)
		c.buffer = nil
		if err != nil {
			return 0, err
		}
		return len(p), nil
	}
	end := bytes.Index(c.buffer, []byte("\r\n\r\n"))
	if end < 0 {
		return len(p), nil
	}
	end += 4
	ordered, err := reorderHeaderBlock(c.buffer[:end])
	if err == nil {
		err = writeAll(c.Conn, ordered)
	}
	if err == nil && end < len(c.buffer) {
		err = writeAll(c.Conn, c.buffer[end:])
	}
	c.buffer = nil
	c.written = true
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func writeAll(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := conn.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func reorderHeaderBlock(block []byte) ([]byte, error) {
	lines := strings.Split(string(block), "\r\n")
	if len(lines) < 3 || !strings.Contains(lines[0], " HTTP/1.") {
		return block, nil
	}
	headers := make(map[string][]string)
	originalNames := make(map[string]string)
	for _, line := range lines[1:] {
		if line == "" {
			continue
		}
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			return nil, fmt.Errorf("stealth: malformed HTTP header line %q", line)
		}
		key := strings.ToLower(strings.TrimSpace(name))
		headers[key] = append(headers[key], strings.TrimSpace(value))
		if _, exists := originalNames[key]; !exists {
			originalNames[key] = name
		}
	}
	var out strings.Builder
	out.WriteString(lines[0] + "\r\n")
	for _, value := range headers["host"] {
		fmt.Fprintf(&out, "%s: %s\r\n", originalNames["host"], value)
	}
	delete(headers, "host")
	for _, name := range browserHeaderOrder {
		key := strings.ToLower(name)
		if key == "content-length" || key == "transfer-encoding" {
			continue
		}
		for _, value := range headers[key] {
			fmt.Fprintf(&out, "%s: %s\r\n", originalNames[key], value)
		}
		delete(headers, key)
	}
	extra := make([]string, 0, len(headers))
	for key := range headers {
		if key == "content-length" || key == "transfer-encoding" {
			continue
		}
		extra = append(extra, key)
	}
	sort.Strings(extra)
	for _, key := range extra {
		for _, value := range headers[key] {
			fmt.Fprintf(&out, "%s: %s\r\n", originalNames[key], value)
		}
	}
	for _, key := range []string{"content-length", "transfer-encoding"} {
		for _, value := range headers[key] {
			fmt.Fprintf(&out, "%s: %s\r\n", originalNames[key], value)
		}
		delete(headers, key)
	}
	out.WriteString("\r\n")
	return []byte(out.String()), nil
}

var browserHeaderOrder = []string{
	"Connection", "Sec-CH-UA", "Sec-CH-UA-Mobile", "Sec-CH-UA-Platform",
	"Upgrade-Insecure-Requests", "User-Agent", "Accept", "Sec-Fetch-Site",
	"Sec-Fetch-Mode", "Sec-Fetch-User", "Sec-Fetch-Dest", "Origin", "Referer",
	"Accept-Encoding", "Accept-Language", "Cache-Control", "Pragma", "Cookie",
	"Upgrade", "Sec-WebSocket-Version", "Sec-WebSocket-Key", "Sec-WebSocket-Extensions",
	"Sec-WebSocket-Protocol", "Content-Type",
}
