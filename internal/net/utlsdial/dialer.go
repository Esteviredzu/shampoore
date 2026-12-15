package utlsdial

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	utls "github.com/refraction-networking/utls"

	"github.com/Esteviredzu/shampoore/internal/netdial"
)

const (
	dialTimeout        = 30 * time.Second
	wsHandshakeTimeout = 10 * time.Second
	idleConnTimeout    = 10 * time.Minute
	keepAlivePeriod    = 30 * time.Second

	happyEyeballsDelay = 250 * time.Millisecond
)

var tlsHandshakeTimeout = 10 * time.Second

func newDialer() *net.Dialer {
	return &net.Dialer{
		Timeout:       dialTimeout,
		KeepAlive:     keepAlivePeriod,
		FallbackDelay: happyEyeballsDelay,
		Control:       netdial.Control,
	}
}

type Profile string

const (
	ProfileChrome  Profile = "chrome"
	ProfileFirefox Profile = "firefox"
	ProfileSafari  Profile = "safari"
	ProfileIOS     Profile = "ios"
	ProfileEdge    Profile = "edge"

	ProfileRandom Profile = "random"

	DefaultProfile = ProfileChrome
)

var supportedProfiles = []string{
	string(ProfileChrome),
	string(ProfileRandom),
	string(ProfileFirefox),
	string(ProfileSafari),
	string(ProfileIOS),
	string(ProfileEdge),
}

func SupportedProfiles() []string {
	return append([]string(nil), supportedProfiles...)
}

var HTTPTransportALPN = []string{"h2", "http/1.1"}

var HTTP1ALPN = []string{"http/1.1"}

var WebSocketALPN = []string{"http/1.1"}

var userAgents = map[Profile]string{
	ProfileChrome:  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
	ProfileFirefox: "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:133.0) Gecko/20100101 Firefox/133.0",
	ProfileSafari:  "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Safari/605.1.15",
	ProfileIOS:     "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Mobile/15E148 Safari/604.1",
	ProfileEdge:    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36 Edg/133.0.0.0",
}

var insecureSkipVerify atomic.Bool

func NormalizeProfile(p Profile) Profile {
	switch Profile(strings.ToLower(strings.TrimSpace(string(p)))) {
	case ProfileFirefox:
		return ProfileFirefox
	case ProfileSafari:
		return ProfileSafari
	case ProfileIOS:
		return ProfileIOS
	case ProfileEdge:
		return ProfileEdge
	case ProfileRandom:
		return ProfileRandom
	case ProfileChrome, "default":
		return ProfileChrome
	default:
		return DefaultProfile
	}
}

type helloProfile struct {
	profile Profile
	hello   utls.ClientHelloID
}

type Fingerprint struct {
	Profile Profile
	Hello   utls.ClientHelloID
	UA      string
	ALPN    []string
}

func Resolve(p Profile) Fingerprint {
	hello, family := resolveHello(p)
	return Fingerprint{
		Profile: family,
		Hello:   hello,
		UA:      userAgentForHello(family, hello),
	}
}

func (f Fingerprint) WithALPN(alpn []string) Fingerprint {
	f.ALPN = append([]string(nil), alpn...)
	return f
}

func userAgentForHello(family Profile, hello utls.ClientHelloID) string {
	version := strings.TrimSpace(hello.Version)
	switch family {
	case ProfileChrome:
		if version != "" && version != "0" {
			return "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + version + ".0.0.0 Safari/537.36"
		}
	case ProfileFirefox:
		if version != "" && version != "0" {
			return "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:" + version + ".0) Gecko/20100101 Firefox/" + version + ".0"
		}
	case ProfileSafari:
		if version != "" && version != "0" {
			return "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/" + version + " Safari/605.1.15"
		}
	case ProfileIOS:
		if version != "" && version != "0" {
			return "Mozilla/5.0 (iPhone; CPU iPhone OS " + strings.ReplaceAll(version, ".", "_") + " like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/" + version + " Mobile/15E148 Safari/604.1"
		}
	case ProfileEdge:
		if version != "" && version != "0" {
			return "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + version + ".0.0.0 Safari/537.36 Edg/" + version + ".0.0.0"
		}
	}
	if ua, ok := userAgents[family]; ok {
		return ua
	}
	return userAgents[DefaultProfile]
}

var randomHelloPool = []helloProfile{
	{ProfileChrome, utls.HelloChrome_Auto},
	{ProfileFirefox, utls.HelloFirefox_Auto},
	{ProfileChrome, utls.HelloChrome_131},
	{ProfileEdge, utls.HelloChrome_131},
}

func pickRandomHello() helloProfile {
	if len(randomHelloPool) == 0 {
		return helloProfile{profile: DefaultProfile, hello: utls.HelloChrome_Auto}
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return randomHelloPool[0]
	}
	idx := int(binary.BigEndian.Uint64(b[:]) % uint64(len(randomHelloPool)))
	return randomHelloPool[idx]
}

func resolveHello(p Profile) (utls.ClientHelloID, Profile) {
	switch NormalizeProfile(p) {
	case ProfileFirefox:
		return utls.HelloFirefox_120, ProfileFirefox
	case ProfileSafari:
		return utls.HelloSafari_16_0, ProfileSafari
	case ProfileIOS:
		return utls.HelloIOS_14, ProfileIOS
	case ProfileEdge:

		return utls.HelloChrome_133, ProfileEdge
	case ProfileRandom:
		chosen := pickRandomHello()
		return chosen.hello, chosen.profile
	default:
		return utls.HelloChrome_133, ProfileChrome
	}
}

func clientHelloID(p Profile) utls.ClientHelloID {
	hello, _ := resolveHello(p)
	return hello
}

func UserAgent(p Profile) string {
	return Resolve(p).UA
}

func DialContext(ctx context.Context, network, addr, serverName string, alpn []string, profile Profile) (net.Conn, error) {
	return DialContextFP(ctx, network, addr, serverName, alpn, Resolve(profile))
}

func DialContextFP(ctx context.Context, network, addr, serverName string, alpn []string, fp Fingerprint) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return nil, errors.New("utlsdial: empty address")
	}
	if network == "" {
		network = "tcp"
	}
	if serverName == "" {
		serverName = HostFromAddr(addr)
	}

	host := HostFromAddr(addr)

	exclude, coolFor := endpointBreakers.plan(host, addr)
	if coolFor > 0 {
		return nil, fmt.Errorf("utlsdial: dial %s: %w (wait %s)", addr, ErrEndpointCoolingDown, coolFor.Round(time.Second))
	}
	_, maxSeg, _ := failedHandshakes.retryPlan(addr)
	tcpStart := time.Now()
	raw, err := dialUTLSTransport(ctx, network, addr, fp, exclude, maxSeg)
	if err != nil {
		if errors.Is(err, netdial.ErrAllAddressesExcluded) {
			if _, cool := endpointBreakers.plan(host, addr); cool > 0 {
				return nil, fmt.Errorf("utlsdial: dial %s: %w", addr, ErrEndpointCoolingDown)
			}
			raw, err = dialUTLSTransport(ctx, network, addr, fp, nil, maxSeg)
		}
		if err != nil {
			return nil, fmt.Errorf("utlsdial: dial %s: %w", addr, err)
		}
	}
	tcpTook := time.Since(tcpStart)

	releaseSlot := func() {}
	endpoint := handshakeEndpointKey(raw)
	if !endpointBreakers.healthy(endpoint) {
		var slotErr error
		releaseSlot, slotErr = handshakeSlots.acquire(ctx, endpoint)
		if slotErr != nil {
			_ = raw.Close()
			return nil, fmt.Errorf("utlsdial: dial %s: %w", addr, slotErr)
		}
	}
	defer releaseSlot()

	cfg := &utls.Config{
		ServerName:         serverName,
		NextProtos:         append([]string(nil), alpn...),
		MinVersion:         utls.VersionTLS12,
		InsecureSkipVerify: insecureSkipVerify.Load(),
	}
	counting := &countingConn{Conn: raw}
	uconn, err := newUConnFP(counting, cfg, fp, alpn)
	if err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("utlsdial: client hello: %w", err)
	}

	handshakeCtx, cancel := context.WithTimeout(ctx, tlsHandshakeTimeout)
	defer cancel()
	if err := uconn.HandshakeContext(handshakeCtx); err != nil {
		failedAddr := raw.RemoteAddr().String()
		logHandshakeFailure(raw, counting.written, tcpTook, err)
		_ = raw.Close()
		failedHandshakes.noteFailure(host, failedAddr)
		if cool := endpointBreakers.noteFailure(host, failedAddr); cool > 0 {
			handshakeLogf("utlsdial: endpoint %s is cooling down for %s after repeated tls handshake timeouts",
				failedAddr, cool)
		}
		return nil, fmt.Errorf("utlsdial: tls handshake %s: %w", serverName, err)
	}
	failedHandshakes.forget(host)
	if remote := raw.RemoteAddr(); remote != nil {
		endpointBreakers.forget(remote.String())
	}
	return &tlsConn{UConn: uconn}, nil
}

func dialUTLSTransport(ctx context.Context, network, addr string, fp Fingerprint, exclude map[string]bool, maxSeg int) (net.Conn, error) {
	proxyURL, err := proxyForTarget(addr)
	if err != nil {
		return nil, err
	}
	if proxyURL == nil {
		return netdial.DialContextExcluding(ctx, network, addr, exclude, maxSeg)
	}
	if proxyURL.Scheme != "http" && proxyURL.Scheme != "https" {
		return nil, fmt.Errorf("utlsdial: unsupported proxy scheme %q", proxyURL.Scheme)
	}

	proxyAddr := proxyURL.Host
	if _, _, splitErr := net.SplitHostPort(proxyAddr); splitErr != nil {
		if proxyURL.Scheme == "https" {
			proxyAddr = net.JoinHostPort(proxyURL.Hostname(), "443")
		} else {
			proxyAddr = net.JoinHostPort(proxyURL.Hostname(), "80")
		}
	}
	conn, err := newDialer().DialContext(ctx, network, proxyAddr)
	if err != nil {
		return nil, fmt.Errorf("utlsdial: dial proxy %s: %w", proxyAddr, err)
	}
	closeOnError := true
	defer func() {
		if closeOnError {
			_ = conn.Close()
		}
	}()

	if proxyURL.Scheme == "https" {
		proxyTLS, err := handshakeUTLS(ctx, conn, proxyURL.Hostname(), HTTP1ALPN, fp)
		if err != nil {
			return nil, fmt.Errorf("utlsdial: proxy TLS handshake: %w", err)
		}
		conn = proxyTLS
	}

	connectCtx := ctx
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		connectCtx, cancel = context.WithTimeout(ctx, tlsHandshakeTimeout)
		defer cancel()
	}
	if deadline, ok := connectCtx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
		defer conn.SetDeadline(time.Time{})
	}

	var request strings.Builder
	fmt.Fprintf(&request, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n", addr, addr)
	if proxyURL.User != nil {
		password, _ := proxyURL.User.Password()
		credentials := proxyURL.User.Username() + ":" + password
		fmt.Fprintf(&request, "Proxy-Authorization: Basic %s\r\n", base64.StdEncoding.EncodeToString([]byte(credentials)))
	}
	request.WriteString("Proxy-Connection: Keep-Alive\r\n\r\n")
	if _, err := io.WriteString(conn, request.String()); err != nil {
		return nil, fmt.Errorf("utlsdial: write CONNECT request: %w", err)
	}

	reader := bufio.NewReader(conn)
	connectRequest := &http.Request{Method: http.MethodConnect}
	response, err := http.ReadResponse(reader, connectRequest)
	if err != nil {
		return nil, fmt.Errorf("utlsdial: read CONNECT response: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		if response.Body != nil {
			_ = response.Body.Close()
		}
		return nil, fmt.Errorf("utlsdial: CONNECT proxy returned %s", response.Status)
	}
	closeOnError = false
	return &bufferedConn{Conn: conn, reader: reader}, nil
}

func handshakeUTLS(ctx context.Context, raw net.Conn, serverName string, alpn []string, fp Fingerprint) (net.Conn, error) {
	cfg := &utls.Config{
		ServerName:         serverName,
		NextProtos:         append([]string(nil), alpn...),
		MinVersion:         utls.VersionTLS12,
		InsecureSkipVerify: insecureSkipVerify.Load(),
	}
	uconn, err := newUConnFP(raw, cfg, fp, alpn)
	if err != nil {
		return nil, err
	}
	handshakeCtx, cancel := context.WithTimeout(ctx, tlsHandshakeTimeout)
	defer cancel()
	if err := uconn.HandshakeContext(handshakeCtx); err != nil {
		return nil, err
	}
	return &tlsConn{UConn: uconn}, nil
}

func proxyForTarget(addr string) (*url.URL, error) {
	host := HostFromAddr(addr)
	if bypassProxy(host, os.Getenv("NO_PROXY"), os.Getenv("no_proxy")) {
		return nil, nil
	}
	raw := firstNonEmpty(os.Getenv("HTTPS_PROXY"), os.Getenv("https_proxy"), os.Getenv("HTTP_PROXY"), os.Getenv("http_proxy"))
	if raw == "" {
		return nil, nil
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return nil, fmt.Errorf("utlsdial: invalid proxy URL %q", raw)
	}
	if u.Scheme == "" {
		u.Scheme = "http"
	}
	return u, nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func bypassProxy(host, upper, lower string) bool {
	for _, raw := range []string{upper, lower} {
		for _, entry := range strings.Split(raw, ",") {
			entry = strings.TrimSpace(entry)
			if entry == "" {
				continue
			}
			if entry == "*" {
				return true
			}
			if strings.Contains(entry, "/") {
				if ip := net.ParseIP(host); ip != nil {
					if _, network, err := net.ParseCIDR(entry); err == nil && network.Contains(ip) {
						return true
					}
				}
				continue
			}
			entryHost := strings.TrimPrefix(entry, ".")
			if parsedHost, _, err := net.SplitHostPort(entryHost); err == nil {
				entryHost = parsedHost
			}
			if host == entryHost || strings.HasSuffix(host, "."+entryHost) {
				return true
			}
		}
	}
	return false
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

func NewHTTPTransport(profile Profile) *http.Transport {
	return NewHTTPTransportFP(Resolve(profile))
}

func NewHTTPTransportFP(fp Fingerprint) *http.Transport {
	tr := newHTTPTransportBase(fp, HTTPTransportALPN)
	tr.ForceAttemptHTTP2 = true
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(true)
	tr.Protocols = protocols
	return tr
}

func NewHTTP1Transport(profile Profile) *http.Transport {
	return NewHTTP1TransportFP(Resolve(profile))
}

func NewHTTP1TransportFP(fp Fingerprint) *http.Transport {
	tr := newHTTPTransportBase(fp, HTTP1ALPN)
	tr.ForceAttemptHTTP2 = false
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(false)
	tr.Protocols = protocols
	return tr
}

func newHTTPTransportBase(fp Fingerprint, alpn []string) *http.Transport {
	return &http.Transport{

		Proxy:       nil,
		DialContext: newDialer().DialContext,
		DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return DialContextFP(ctx, network, addr, HostFromAddr(addr), alpn, fp)
		},
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   100,
		IdleConnTimeout:       idleConnTimeout,
		TLSHandshakeTimeout:   tlsHandshakeTimeout,
		ExpectContinueTimeout: time.Second,
	}
}

func NewWebSocketDialer(profile Profile) *websocket.Dialer {
	return NewWebSocketDialerFP(Resolve(profile))
}

func NewWebSocketDialerFP(fp Fingerprint) *websocket.Dialer {
	d := &websocket.Dialer{
		HandshakeTimeout: wsHandshakeTimeout,
		NetDialContext:   newDialer().DialContext,
	}
	d.NetDialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return DialContextFP(ctx, network, addr, HostFromAddr(addr), WebSocketALPN, fp)
	}
	return d
}

func HostFromAddr(addr string) string {
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return strings.Trim(host, "[]")
	}
	return strings.Trim(strings.TrimSpace(addr), "[]")
}

func newUConn(raw net.Conn, cfg *utls.Config, profile Profile, alpn []string) (*utls.UConn, error) {
	return newUConnFP(raw, cfg, Resolve(profile), alpn)
}

func newUConnFP(raw net.Conn, cfg *utls.Config, fp Fingerprint, alpn []string) (*utls.UConn, error) {
	hello := fp.Hello
	if hello == (utls.ClientHelloID{}) {
		hello = Resolve(fp.Profile).Hello
	}
	if len(alpn) == 0 {
		return utls.UClient(raw, cfg, hello), nil
	}
	spec, err := utls.UTLSIdToSpec(hello)
	if err != nil {
		return nil, err
	}
	presetALPN := alpnProtocols(&spec)
	if !setALPN(&spec, alpn) {
		spec.Extensions = append(spec.Extensions, &utls.ALPNExtension{
			AlpnProtocols: append([]string(nil), alpn...),
		})
		presetALPN = nil
	}

	droppedALPS := false
	if isHTTP1Only(alpn) {
		droppedALPS = dropApplicationSettings(&spec)
	}
	if !droppedALPS && equalProtocols(presetALPN, alpn) {
		return utls.UClient(raw, cfg, hello), nil
	}

	uconn := utls.UClient(raw, cfg, utls.HelloCustom)
	if err := uconn.ApplyPreset(&spec); err != nil {
		return nil, err
	}
	return uconn, nil
}

func setALPN(spec *utls.ClientHelloSpec, alpn []string) bool {
	for _, ext := range spec.Extensions {
		if a, ok := ext.(*utls.ALPNExtension); ok {
			a.AlpnProtocols = append([]string(nil), alpn...)
			return true
		}
	}
	return false
}

func alpnProtocols(spec *utls.ClientHelloSpec) []string {
	for _, ext := range spec.Extensions {
		if a, ok := ext.(*utls.ALPNExtension); ok {
			return append([]string(nil), a.AlpnProtocols...)
		}
	}
	return nil
}

func equalProtocols(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func isHTTP1Only(alpn []string) bool {
	if len(alpn) == 0 {
		return false
	}
	for _, proto := range alpn {
		if proto != "http/1.1" {
			return false
		}
	}
	return true
}

func dropApplicationSettings(spec *utls.ClientHelloSpec) bool {
	kept := spec.Extensions[:0]
	dropped := false
	for _, ext := range spec.Extensions {
		switch ext.(type) {
		case *utls.ApplicationSettingsExtension, *utls.ApplicationSettingsExtensionNew:
			dropped = true
			continue
		}
		kept = append(kept, ext)
	}
	spec.Extensions = kept
	return dropped
}

type tlsConn struct {
	*utls.UConn
}

func (c *tlsConn) ConnectionState() tls.ConnectionState {
	s := c.UConn.ConnectionState()
	return tls.ConnectionState{
		Version:                     s.Version,
		HandshakeComplete:           s.HandshakeComplete,
		DidResume:                   s.DidResume,
		CipherSuite:                 s.CipherSuite,
		NegotiatedProtocol:          s.NegotiatedProtocol,
		NegotiatedProtocolIsMutual:  s.NegotiatedProtocolIsMutual,
		ServerName:                  s.ServerName,
		PeerCertificates:            s.PeerCertificates,
		VerifiedChains:              s.VerifiedChains,
		SignedCertificateTimestamps: s.SignedCertificateTimestamps,
		OCSPResponse:                s.OCSPResponse,
		TLSUnique:                   s.TLSUnique,
		ECHAccepted:                 s.ECHAccepted,
	}
}
