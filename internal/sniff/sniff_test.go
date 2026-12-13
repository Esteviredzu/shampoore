package sniff

import (
	"errors"
	"testing"
)

func TestSniffTLSServerName(t *testing.T) {
	hello := buildClientHello(t, "example.com")
	res, err := Sniff(hello)
	if err != nil {
		t.Fatalf("sniff: %v", err)
	}
	if res.Protocol != ProtocolTLS {
		t.Fatalf("protocol = %v, want tls", res.Protocol)
	}
	if res.Host != "example.com" {
		t.Fatalf("host = %q, want example.com", res.Host)
	}
	if res.NeedMore {
		t.Fatal("complete ClientHello reported NeedMore")
	}
}

func TestSniffTLSSecondHandshakeShape(t *testing.T) {
	hello := buildClientHelloWithALPN(t, "cdn.example.org")
	res, err := Sniff(hello)
	if err != nil {
		t.Fatalf("sniff: %v", err)
	}
	if res.Host != "cdn.example.org" {
		t.Fatalf("host = %q", res.Host)
	}
}

func TestSniffTLSNeedMoreForEveryPrefix(t *testing.T) {
	hello := buildClientHello(t, "need.more.example")

	for size := 1; size < len(hello)-1; size++ {
		res, err := Sniff(hello[:size])
		if errors.Is(err, ErrNotSniffable) {
			t.Fatalf("prefix of %d/%d bytes was rejected", size, len(hello))
		}
		if err != nil {
			t.Fatalf("prefix of %d bytes: %v", size, err)
		}
		if !res.NeedMore {
			t.Fatalf("prefix of %d bytes reported NeedMore=false", size)
		}
		if res.Host != "" {

			if size != len(hello) {
				t.Fatalf("prefix of %d bytes produced host %q", size, res.Host)
			}
		}
	}
}

func TestSniffHTTPHostHeader(t *testing.T) {
	req := []byte("GET /index.html HTTP/1.1\r\nHost: Example.COM:8080\r\nUser-Agent: x\r\n\r\n")
	res, err := Sniff(req)
	if err != nil {
		t.Fatalf("sniff: %v", err)
	}
	if res.Protocol != ProtocolHTTP1 || res.Host != "example.com" {
		t.Fatalf("res = %+v", res)
	}
}

func TestSniffHTTPNeedMoreUntilBlankLine(t *testing.T) {
	full := []byte("GET / HTTP/1.1\r\nHost: partial.example\r\n\r\n")
	for size := 1; size < len(full); size++ {
		res, err := Sniff(full[:size])
		if err != nil {
			t.Fatalf("prefix %d: %v", size, err)
		}
		if !res.NeedMore {
			t.Fatalf("prefix %d reported NeedMore=false (host=%q)", size, res.Host)
		}
	}
	res, err := Sniff(full)
	if err != nil || res.Host != "partial.example" {
		t.Fatalf("complete request: %+v %v", res, err)
	}
}

func TestSniffHTTPConnectAuthority(t *testing.T) {
	req := []byte("CONNECT tunnel.example:443 HTTP/1.1\r\n\r\n")
	res, err := Sniff(req)
	if err != nil {
		t.Fatalf("sniff: %v", err)
	}
	if res.Host != "tunnel.example" {
		t.Fatalf("host = %q", res.Host)
	}
}

func TestSniffHTTP2PrefaceIsNotSniffable(t *testing.T) {
	preface := []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
	res, err := Sniff(preface)
	if err != nil {
		t.Fatalf("sniff: %v", err)
	}
	if res.Protocol != ProtocolHTTP2 || res.Host != "" {
		t.Fatalf("res = %+v", res)
	}
}

func TestSniffHTTP2PartialPrefixNeedsMore(t *testing.T) {
	preface := []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
	for size := 1; size < len(preface); size++ {
		res, err := Sniff(preface[:size])
		if err != nil {
			t.Fatalf("prefix %d: %v", size, err)
		}
		if !res.NeedMore && res.Protocol == ProtocolUnknown {
			t.Fatalf("prefix %d gave neither NeedMore nor a protocol", size)
		}
	}
}

func TestSniffRejectsBinaryJunk(t *testing.T) {
	for _, junk := range [][]byte{
		{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07},
		{0x17, 0x03, 0x03, 0x00, 0x10},
	} {
		if _, err := Sniff(junk); err == nil {
			t.Fatalf("%v was accepted as sniffable", junk)
		}
	}
}

func TestSniffTLSNonClientHelloDoesNotWait(t *testing.T) {
	serverHello := []byte{0x16, 0x03, 0x01, 0x00, 0x04, 0x02, 0x00, 0x00, 0x00}
	res, err := Sniff(serverHello)
	if err != nil {
		t.Fatalf("sniff: %v", err)
	}
	if res.NeedMore {
		t.Fatal("non-ClientHello reported NeedMore")
	}
	if res.Host != "" {
		t.Fatalf("host = %q, want empty", res.Host)
	}
}

func TestSniffSSHAndOtherProtocolsAreNotSniffable(t *testing.T) {
	if _, err := Sniff([]byte("SSH-2.0-OpenSSH_9.0\r\n")); !errors.Is(err, ErrNotSniffable) {
		t.Fatalf("SSH error = %v, want ErrNotSniffable", err)
	}
}

func TestSniffEmptyBufferNeedsMore(t *testing.T) {
	res, err := Sniff(nil)
	if err != nil || !res.NeedMore {
		t.Fatalf("res = %+v err = %v", res, err)
	}
}

func TestSniffTLSWithoutSNI(t *testing.T) {

	hello := buildClientHello(t, "")
	res, err := Sniff(hello)
	if err != nil {
		t.Fatalf("sniff: %v", err)
	}
	if res.Host != "" {
		t.Fatalf("host = %q, want empty", res.Host)
	}
}

func TestCanonicalHost(t *testing.T) {
	cases := map[string]string{
		"Example.COM":        "example.com",
		"example.com.":       "example.com",
		"example.com:443":    "example.com",
		"[2001:db8::1]:443":  "2001:db8::1",
		"2001:db8::1":        "2001:db8::1",
		"  spaced.example  ": "spaced.example",
		"":                   "",
		"пример.рф":          "",
	}
	for in, want := range cases {
		if got := canonicalHost(in); got != want {
			t.Errorf("canonicalHost(%q) = %q, want %q", in, got, want)
		}
	}
}
