package livekit

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestBypassHostsCoversEveryResolvedAddress(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()

	host, port, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatalf("split host: %v", err)
	}

	p := &Provider{cfg: Config{SignalURL: "ws://" + net.JoinHostPort(host, port)}}
	hosts := p.BypassHosts()
	if len(hosts) == 0 {
		t.Fatal("no bypass hosts for the signal URL")
	}

	seenHost, seenAddr := false, false
	for _, h := range hosts {
		if h == host {
			seenHost = true
		}
		if ip := net.ParseIP(h); ip != nil {
			seenAddr = true
		}
	}
	if !seenHost {
		t.Fatalf("bypass hosts do not include the signal host %q: %v", host, hosts)
	}

	if !seenAddr {
		t.Fatalf("bypass hosts have no resolved address: %v", hosts)
	}
}

func TestBypassHostsDeduplicatesEntries(t *testing.T) {
	p := &Provider{cfg: Config{SignalURL: "wss://127.0.0.1:7880"}}
	hosts := p.BypassHosts()
	seen := make(map[string]int, len(hosts))
	for _, h := range hosts {
		seen[h]++
	}
	for h, n := range seen {
		if n > 1 {
			t.Fatalf("bypass host %q repeated %d times", h, n)
		}
	}
}
