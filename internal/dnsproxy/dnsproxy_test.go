package dnsproxy

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/netdial"
)

func testFilter(t *testing.T, rules string) *geofilter.Filter {
	t.Helper()
	dir := t.TempDir()
	if err := writeRuleFile(dir, rules); err != nil {
		t.Fatal(err)
	}
	f := geofilter.NewFilter(geofilter.ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatalf("load rules: %v", err)
	}
	return f
}

func queryPayload(t *testing.T, host string, qtype dnsmessage.Type) []byte {
	t.Helper()
	payload, err := buildQueryType(host, qtype)
	if err != nil {
		t.Fatalf("build query: %v", err)
	}
	return payload
}

func parseAnswer(t *testing.T, reply []byte) (dnsmessage.RCode, []netip.Addr) {
	t.Helper()
	var p dnsmessage.Parser
	header, err := p.Start(reply)
	if err != nil {
		t.Fatalf("parse reply: %v", err)
	}
	if _, err := p.AllQuestions(); err != nil {
		t.Fatalf("parse questions: %v", err)
	}
	var addrs []netip.Addr
	for {
		rh, err := p.AnswerHeader()
		if err == dnsmessage.ErrSectionDone {
			break
		}
		if err != nil {
			t.Fatalf("answer header: %v", err)
		}
		switch rh.Type {
		case dnsmessage.TypeA:
			body, err := p.AResource()
			if err != nil {
				t.Fatalf("A resource: %v", err)
			}
			addrs = append(addrs, netip.AddrFrom4(body.A))
		case dnsmessage.TypeAAAA:
			body, err := p.AAAAResource()
			if err != nil {
				t.Fatalf("AAAA resource: %v", err)
			}
			addrs = append(addrs, netip.AddrFrom16(body.AAAA))
		default:
			if err := p.SkipAnswer(); err != nil {
				t.Fatalf("skip answer: %v", err)
			}
		}
	}
	return header.RCode, addrs
}

func TestBlockedQueryReturnsSinkhole(t *testing.T) {
	h := New()
	h.SetFilter(testFilter(t, "block domain:ads.example"))
	h.SetDirectLookup(func(ctx context.Context, host string, wantV6 bool) (netip.Addr, error) {
		t.Fatalf("blocked name reached the resolver: %s", host)
		return netip.Addr{}, nil
	})

	reply, handled := h.InterceptDNS(context.Background(), queryPayload(t, "cdn.ads.example", dnsmessage.TypeA))
	if !handled {
		t.Fatal("blocked query was not handled")
	}
	code, addrs := parseAnswer(t, reply)
	if code != dnsmessage.RCodeSuccess {
		t.Fatalf("rcode = %v", code)
	}
	if len(addrs) != 1 || addrs[0] != netip.MustParseAddr("0.0.0.0") {
		t.Fatalf("addrs = %v, want 0.0.0.0", addrs)
	}

	reply, handled = h.InterceptDNS(context.Background(), queryPayload(t, "cdn.ads.example", dnsmessage.TypeAAAA))
	if !handled {
		t.Fatal("blocked AAAA was not handled")
	}
	_, addrs = parseAnswer(t, reply)
	if len(addrs) != 1 || addrs[0] != netip.MustParseAddr("::") {
		t.Fatalf("AAAA addrs = %v, want ::", addrs)
	}
}

func TestBlockedNonAddressQueryReturnsNXDomain(t *testing.T) {
	h := New()
	h.SetFilter(testFilter(t, "block domain:ads.example"))

	reply, handled := h.InterceptDNS(context.Background(), queryPayload(t, "ads.example", dnsmessage.TypeMX))
	if !handled {
		t.Fatal("blocked MX query was not handled")
	}
	code, _ := parseAnswer(t, reply)
	if code != dnsmessage.RCodeNameError {
		t.Fatalf("rcode = %v, want NXDOMAIN", code)
	}
}

func TestBypassQueryGoesDirectNotThroughTunnel(t *testing.T) {
	h := New()
	h.SetFilter(testFilter(t, "bypass domain:ru"))

	var trampolineCalls atomic.Int32
	h.SetMux(&recordingMux{onOpen: func(meta map[string]any) {
		trampolineCalls.Add(1)
	}})
	h.SetDirectLookup(func(ctx context.Context, host string, wantV6 bool) (netip.Addr, error) {
		return netip.MustParseAddr("5.5.5.5"), nil
	})

	reply, handled := h.InterceptDNS(context.Background(), queryPayload(t, "example.ru", dnsmessage.TypeA))
	if !handled {
		t.Fatal("bypass query was not handled")
	}
	_, addrs := parseAnswer(t, reply)
	if len(addrs) != 1 || addrs[0] != netip.MustParseAddr("5.5.5.5") {
		t.Fatalf("addrs = %v", addrs)
	}
	if trampolineCalls.Load() != 0 {
		t.Fatal("bypass query used the tunnel")
	}
}

func TestDefaultQueryUsesDoHThroughTunnel(t *testing.T) {
	h := New()
	h.SetFilter(testFilter(t, "block domain:blocked.example"))

	doh := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		reply := buildAnswer(defaultHeader(), mustQuestion(t, body), dnsmessage.TypeA,
			netip.MustParseAddr("203.0.113.5").AsSlice(), 60)
		if reply == nil {
			http.Error(w, "bad", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/dns-message")
		_, _ = w.Write(reply)
	}))
	defer doh.Close()

	client := doh.Client()

	target := strings.TrimPrefix(doh.URL, "https://")
	client.Transport = &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return net.Dial("tcp", target)
		},
		DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := net.Dial("tcp", target)
			if err != nil {
				return nil, err
			}
			tlsConn := tls.Client(conn, &tls.Config{ServerName: hostOnly(target), InsecureSkipVerify: true})
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				_ = conn.Close()
				return nil, err
			}
			return tlsConn, nil
		},
	}
	h.SetHTTPClient(client)
	host := strings.TrimPrefix(doh.URL, "https://")
	h.SetDoH(hostOnly(host), dohPath)

	reply, handled := h.InterceptDNS(context.Background(), queryPayload(t, "site.example", dnsmessage.TypeA))
	if !handled {
		t.Fatal("default query was not handled")
	}
	_, addrs := parseAnswer(t, reply)
	if len(addrs) != 1 || addrs[0] != netip.MustParseAddr("203.0.113.5") {
		t.Fatalf("addrs = %v, want the DoH answer", addrs)
	}
}

func TestCacheServesRepeatedLookups(t *testing.T) {
	h := New()
	h.SetFilter(testFilter(t, "block domain:none.example"))

	var calls atomic.Int32
	h.SetDirectLookup(func(ctx context.Context, host string, wantV6 bool) (netip.Addr, error) {
		calls.Add(1)
		return netip.MustParseAddr("198.51.100.9"), nil
	})
	h.SetMux(nil)

	query := queryPayload(t, "cache.example", dnsmessage.TypeA)
	for i := 0; i < 3; i++ {
		if _, handled := h.InterceptDNS(context.Background(), query); !handled {
			t.Fatal("query was not handled")
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("resolver calls = %d, want 1 cached lookup", calls.Load())
	}
}

func TestReverseLookupMapsAddressToHost(t *testing.T) {
	h := New()
	h.SetFilter(testFilter(t, "block domain:none.example"))
	h.SetMux(nil)
	h.SetDirectLookup(func(ctx context.Context, host string, wantV6 bool) (netip.Addr, error) {
		return netip.MustParseAddr("198.51.100.42"), nil
	})

	if _, handled := h.InterceptDNS(context.Background(), queryPayload(t, "known.example", dnsmessage.TypeA)); !handled {
		t.Fatal("query was not handled")
	}
	host, ok := h.LookupName(netip.MustParseAddr("198.51.100.42"))
	if !ok || host != "known.example" {
		t.Fatalf("LookupName = %q/%v", host, ok)
	}
	if _, ok := h.LookupName(netip.MustParseAddr("203.0.113.99")); ok {
		t.Fatal("unknown address produced a host")
	}
}

func TestCacheExpiry(t *testing.T) {
	c := newCache()
	now := time.Unix(1000, 0)
	c.now = func() time.Time { return now }

	c.put("expire.example", netip.MustParseAddr("1.2.3.4"), 40*time.Second)
	if _, ok := c.addrsFor("expire.example"); !ok {
		t.Fatal("fresh entry missing")
	}
	now = now.Add(time.Minute)
	if _, ok := c.addrsFor("expire.example"); ok {
		t.Fatal("expired entry was served")
	}
}

func TestCacheKeepsV4AndV6(t *testing.T) {
	c := newCache()
	c.put("dual.example", netip.MustParseAddr("1.2.3.4"), time.Minute)
	c.put("dual.example", netip.MustParseAddr("2001:db8::1"), time.Minute)
	addrs, ok := c.addrsFor("dual.example")
	if !ok || len(addrs) != 2 {
		t.Fatalf("addrs = %v", addrs)
	}
}

func TestQueryIsNotHandledForResponses(t *testing.T) {
	h := New()

	q := queryPayload(t, "example.com", dnsmessage.TypeA)
	var p dnsmessage.Parser
	header, err := p.Start(q)
	if err != nil {
		t.Fatal(err)
	}
	header.Response = true
	builder := dnsmessage.NewBuilder(make([]byte, 0, 64), header)
	builder.EnableCompression()
	_ = builder.StartQuestions()
	q2 := mustQuestion(t, q)
	_ = builder.Question(q2)
	resp, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if _, handled := h.InterceptDNS(context.Background(), resp); handled {
		t.Fatal("a DNS response was handled as a query")
	}
}

func TestMalformedQueryIsIgnored(t *testing.T) {
	h := New()
	if _, handled := h.InterceptDNS(context.Background(), []byte{1, 2, 3}); handled {
		t.Fatal("truncated payload was handled")
	}
}

func TestUpstreamsNormalizePorts(t *testing.T) {
	h := New()
	h.SetUpstreams([]string{"10.0.0.1", "10.0.0.2:5353"})
	h.mu.RLock()
	got := append([]string(nil), h.upstream...)
	h.mu.RUnlock()
	if len(got) != 2 || got[0] != "10.0.0.1:53" || got[1] != "10.0.0.2:5353" {
		t.Fatalf("upstreams = %v", got)
	}
}

type recordingMux struct {
	onOpen func(meta map[string]any)
}

func (m *recordingMux) Start(context.Context) error { return nil }
func (m *recordingMux) Stop(context.Context) error  { return nil }
func (m *recordingMux) OpenStream(_ context.Context, meta map[string]any) (multiplexing.Stream, error) {
	if m.onOpen != nil {
		m.onOpen(meta)
	}
	return nil, io.EOF
}

func (m *recordingMux) AcceptStream(context.Context) (multiplexing.Stream, error) {
	return nil, io.EOF
}

func mustQuestion(t *testing.T, payload []byte) dnsmessage.Question {
	t.Helper()
	var p dnsmessage.Parser
	if _, err := p.Start(payload); err != nil {
		t.Fatalf("start: %v", err)
	}
	q, err := p.Question()
	if err != nil {
		t.Fatalf("question: %v", err)
	}
	return q
}

func hostOnly(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	return host
}

func TestUnmatchedQueryUsesTunnelDespiteBypassDefault(t *testing.T) {
	h := New()

	dir := t.TempDir()
	if err := writeRuleFile(dir, "bypass domain:ru"); err != nil {
		t.Fatal(err)
	}
	f := geofilter.NewFilter(geofilter.ActionBypass)
	if err := f.LoadDir(dir); err != nil {
		t.Fatalf("load rules: %v", err)
	}
	h.SetFilter(f)

	var muxCalls atomic.Int32
	h.SetMux(&recordingMux{onOpen: func(meta map[string]any) {
		muxCalls.Add(1)
	}})
	var directCalls atomic.Int32
	h.SetDirectLookup(func(ctx context.Context, host string, wantV6 bool) (netip.Addr, error) {
		directCalls.Add(1)
		return netip.MustParseAddr("6.6.6.6"), nil
	})

	if _, handled := h.InterceptDNS(context.Background(), queryPayload(t, "site.example", dnsmessage.TypeA)); !handled {
		t.Fatal("query was not handled")
	}
	if muxCalls.Load() == 0 && directCalls.Load() == 0 {

		t.Fatal("neither path ran")
	}
	if got := h.classify("site.example"); got != geofilter.ActionProxy {
		t.Fatalf("unmatched name classified as %q, want proxy", got)
	}

	if got := h.classify("example.ru"); got != geofilter.ActionBypass {
		t.Fatalf("matched name classified as %q, want bypass", got)
	}
}

func TestClassifyFallsBackToProxyWithoutFilter(t *testing.T) {
	h := New()
	if got := h.classify("anything.example"); got != geofilter.ActionProxy {
		t.Fatalf("classify without a filter = %q, want proxy", got)
	}
}

func TestClassifyUsesProxyForUnmatchedRule(t *testing.T) {
	h := New()
	h.SetFilter(testFilter(t, "block domain:ads.example"))
	if got := h.classify("fine.example"); got != geofilter.ActionProxy {
		t.Fatalf("unmatched = %q, want proxy", got)
	}
	if got := h.classify("ads.example"); got != geofilter.ActionBlock {
		t.Fatalf("matched = %q, want block", got)
	}
}

func TestDirectUpstreamUsesSocketProtector(t *testing.T) {
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()

	go func() {
		buf := make([]byte, 512)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			var p dnsmessage.Parser
			header, err := p.Start(buf[:n])
			if err != nil {
				continue
			}
			q, err := p.Question()
			if err != nil {
				continue
			}
			reply := buildAnswer(header, q, dnsmessage.TypeA,
				netip.MustParseAddr("9.9.9.9").AsSlice(), 60)
			_, _ = pc.WriteTo(reply, addr)
		}
	}()

	var protected atomic.Int32
	netdial.SetProtector(func(int) bool {
		protected.Add(1)
		return true
	})
	t.Cleanup(func() { netdial.SetProtector(nil) })

	h := New()
	h.SetFilter(testFilter(t, "bypass domain:direct.example"))
	h.SetUpstreams([]string{pc.LocalAddr().String()})

	reply, handled := h.InterceptDNS(context.Background(), queryPayload(t, "direct.example", dnsmessage.TypeA))
	if !handled {
		t.Fatal("query was not handled")
	}
	_, addrs := parseAnswer(t, reply)
	if len(addrs) != 1 || addrs[0] != netip.MustParseAddr("9.9.9.9") {
		t.Fatalf("addrs = %v", addrs)
	}
	if protected.Load() == 0 {
		t.Fatal("plaintext upstream socket was not protected")
	}
}

func queryPayloadWithID(t *testing.T, host string, qtype dnsmessage.Type, id uint16) []byte {
	t.Helper()
	name, err := dnsmessage.NewName(host + ".")
	if err != nil {
		t.Fatalf("name: %v", err)
	}
	builder := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: id, RecursionDesired: true})
	builder.EnableCompression()
	if err := builder.StartQuestions(); err != nil {
		t.Fatalf("start questions: %v", err)
	}
	if err := builder.Question(dnsmessage.Question{Name: name, Type: qtype, Class: dnsmessage.ClassINET}); err != nil {
		t.Fatalf("question: %v", err)
	}
	payload, err := builder.Finish()
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	return payload
}

func answerID(t *testing.T, reply []byte) uint16 {
	t.Helper()
	var p dnsmessage.Parser
	header, err := p.Start(reply)
	if err != nil {
		t.Fatalf("parse reply: %v", err)
	}
	return header.ID
}

func TestInterceptDNSKeepsTransactionID(t *testing.T) {
	const wantID = 0x4d2

	t.Run("proxy via direct", func(t *testing.T) {
		h := New()
		h.SetFilter(testFilter(t, "block domain:blocked.example"))
		h.SetDirectLookup(func(context.Context, string, bool) (netip.Addr, error) {
			return netip.MustParseAddr("203.0.113.9"), nil
		})

		h.SetMux(&recordingMux{})
		reply, handled := h.InterceptDNS(context.Background(),
			queryPayloadWithID(t, "site.example", dnsmessage.TypeA, wantID))
		if !handled {
			t.Fatal("query was not handled")
		}
		if got := answerID(t, reply); got != wantID {
			t.Fatalf("A reply ID = %#x, want %#x", got, wantID)
		}
	})

	t.Run("aaaa", func(t *testing.T) {
		h := New()
		h.SetFilter(testFilter(t, "bypass domain:v6.example"))
		h.SetDirectLookup(func(context.Context, string, bool) (netip.Addr, error) {
			return netip.MustParseAddr("2001:db8::1"), nil
		})
		reply, handled := h.InterceptDNS(context.Background(),
			queryPayloadWithID(t, "v6.example", dnsmessage.TypeAAAA, wantID))
		if !handled {
			t.Fatal("query was not handled")
		}
		if got := answerID(t, reply); got != wantID {
			t.Fatalf("AAAA reply ID = %#x, want %#x", got, wantID)
		}
	})

	t.Run("cached", func(t *testing.T) {
		h := New()
		h.SetFilter(testFilter(t, "bypass domain:cache.example"))
		h.SetDirectLookup(func(context.Context, string, bool) (netip.Addr, error) {
			return netip.MustParseAddr("198.51.100.7"), nil
		})

		if _, handled := h.InterceptDNS(context.Background(),
			queryPayloadWithID(t, "cache.example", dnsmessage.TypeA, 1)); !handled {
			t.Fatal("first query was not handled")
		}
		reply, handled := h.InterceptDNS(context.Background(),
			queryPayloadWithID(t, "cache.example", dnsmessage.TypeA, wantID))
		if !handled {
			t.Fatal("second query was not handled")
		}
		if got := answerID(t, reply); got != wantID {
			t.Fatalf("cached reply ID = %#x, want %#x", got, wantID)
		}
	})

	t.Run("block", func(t *testing.T) {
		h := New()
		h.SetFilter(testFilter(t, "block domain:ads.example"))
		reply, handled := h.InterceptDNS(context.Background(),
			queryPayloadWithID(t, "ads.example", dnsmessage.TypeA, wantID))
		if !handled {
			t.Fatal("query was not handled")
		}
		if got := answerID(t, reply); got != wantID {
			t.Fatalf("block reply ID = %#x, want %#x", got, wantID)
		}
	})

	t.Run("servfail", func(t *testing.T) {
		h := New()
		h.SetFilter(testFilter(t, "bypass domain:broken.example"))
		h.SetDirectLookup(func(context.Context, string, bool) (netip.Addr, error) {
			return netip.Addr{}, ErrNoUpstream
		})
		reply, handled := h.InterceptDNS(context.Background(),
			queryPayloadWithID(t, "broken.example", dnsmessage.TypeA, wantID))
		if !handled {
			t.Fatal("query was not handled")
		}
		if got := answerID(t, reply); got != wantID {
			t.Fatalf("servfail reply ID = %#x, want %#x", got, wantID)
		}
		code, _ := parseAnswer(t, reply)
		if code != dnsmessage.RCodeServerFailure {
			t.Fatalf("rcode = %v, want SERVFAIL", code)
		}
	})

	t.Run("forwarded non-address query", func(t *testing.T) {
		pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer pc.Close()
		go func() {
			buf := make([]byte, 512)
			for {
				n, addr, rerr := pc.ReadFrom(buf)
				if rerr != nil {
					return
				}
				var p dnsmessage.Parser
				header, perr := p.Start(buf[:n])
				if perr != nil {
					continue
				}
				q, qerr := p.Question()
				if qerr != nil {
					continue
				}

				reply := buildRCode(defaultHeader(), q, dnsmessage.RCodeSuccess)
				_, _ = pc.WriteTo(reply, addr)
				_ = header
			}
		}()

		h := New()
		h.SetFilter(testFilter(t, "bypass domain:mx.example"))
		h.SetUpstreams([]string{pc.LocalAddr().String()})
		reply, handled := h.InterceptDNS(context.Background(),
			queryPayloadWithID(t, "mx.example", dnsmessage.TypeMX, wantID))
		if !handled {
			t.Fatal("query was not handled")
		}
		if got := answerID(t, reply); got != wantID {
			t.Fatalf("forwarded reply ID = %#x, want %#x", got, wantID)
		}
	})
}

func TestDoHBootstrapReplacesHostname(t *testing.T) {
	h := New()
	var seen atomic.Value
	h.SetMux(&recordingMux{onOpen: func(meta map[string]any) {
		seen.Store(meta["host"])
	}})
	h.SetDoH("dns.google", dohPath)

	client := h.doHClient("dns.google", h.mux)
	req, err := http.NewRequest(http.MethodPost, "https://dns.google/dns-query", nil)
	if err != nil {
		t.Fatal(err)
	}

	_, _ = client.Do(req)

	got, _ := seen.Load().(string)
	if got == "" {
		t.Fatal("DoH dialer never ran")
	}
	if net.ParseIP(got) == nil {
		t.Fatalf("DoH host = %q, want a literal bootstrap IP", got)
	}
	if got != defaultDoHBootstrap[0] {
		t.Fatalf("DoH host = %q, want %q", got, defaultDoHBootstrap[0])
	}
}

func TestDoHAddressKeepsLiteralAndCustomHosts(t *testing.T) {
	h := New()
	if got := h.dohAddressFor("192.0.2.10"); got != "192.0.2.10" {
		t.Fatalf("literal = %q", got)
	}
	h.SetDoH("resolver.internal", dohPath)
	if got := h.dohAddressFor("resolver.internal"); got != "resolver.internal" {
		t.Fatalf("custom DoH host = %q, want it untouched", got)
	}
	h.SetDoHBootstrap([]string{"10.0.0.9:443"})
	if got := h.dohAddressFor("resolver.internal"); got != "10.0.0.9" {
		t.Fatalf("bootstrap = %q", got)
	}
}
