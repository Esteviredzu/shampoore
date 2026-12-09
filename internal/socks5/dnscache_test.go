package socks5

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
)

func TestDNSCacheCachesPositiveAndNegative(t *testing.T) {
	c := newDNSCache()
	now := time.Unix(1000, 0)
	c.now = func() time.Time { return now }

	c.put("example.com", []net.IP{net.ParseIP("1.2.3.4")}, nil)
	ips, ok, err := c.get("example.com")
	if !ok || err != nil || len(ips) != 1 || !ips[0].Equal(net.ParseIP("1.2.3.4")) {
		t.Fatalf("positive hit = %v/%v/%v", ips, ok, err)
	}

	now = now.Add(dnsCacheTTL + time.Second)
	if _, ok, _ := c.get("example.com"); ok {
		t.Fatal("expired positive entry was served")
	}

	c.put("missing.example", nil, errors.New("nxdomain"))
	if _, ok, err := c.get("missing.example"); !ok || err == nil {
		t.Fatal("negative entry was not cached")
	}
	now = now.Add(dnsNegativeTTL + time.Second)
	if _, ok, _ := c.get("missing.example"); ok {
		t.Fatal("expired negative entry was served")
	}
}

func TestRemoteHandlerCachesGeoLookups(t *testing.T) {
	h := NewRemoteHandler(context.Background(), nil, nil, 32768, false)
	h.SetGeoFilter(geofilter.NewFilter(geofilter.ActionBypass), true)

	var calls atomic.Int32
	h.lookupIP = func(context.Context, string) ([]net.IP, error) {
		calls.Add(1)
		return []net.IP{net.ParseIP("10.0.0.1")}, nil
	}

	for i := 0; i < 3; i++ {
		_, _ = h.blockedDestination(context.Background(), "example.com")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("DNS lookups = %d, want 1 cached lookup", got)
	}

	_, _ = h.blockedDestination(context.Background(), "other.example")
	if got := calls.Load(); got != 2 {
		t.Fatalf("DNS lookups after a new host = %d, want 2", got)
	}
}
