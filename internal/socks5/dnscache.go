package socks5

import (
	"net"
	"sync"
	"time"
)

const (
	dnsCacheTTL        = 5 * time.Minute
	dnsNegativeTTL     = 30 * time.Second
	dnsCacheMaxEntries = 4096
)

type dnsCacheEntry struct {
	ips     []net.IP
	err     error
	expires time.Time
}

type dnsCache struct {
	mu      sync.Mutex
	entries map[string]dnsCacheEntry
	now     func() time.Time
}

func newDNSCache() *dnsCache {
	return &dnsCache{
		entries: make(map[string]dnsCacheEntry),
		now:     time.Now,
	}
}

func (c *dnsCache) get(host string) ([]net.IP, bool, error) {
	if c == nil {
		return nil, false, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[host]
	if !ok {
		return nil, false, nil
	}
	if !c.now().Before(entry.expires) {
		delete(c.entries, host)
		return nil, false, nil
	}
	return entry.ips, true, entry.err
}

func (c *dnsCache) put(host string, ips []net.IP, err error) {
	if c == nil || host == "" {
		return
	}
	ttl := dnsCacheTTL
	if err != nil {
		ttl = dnsNegativeTTL
	}
	entry := dnsCacheEntry{
		ips:     append([]net.IP(nil), ips...),
		err:     err,
		expires: c.now().Add(ttl),
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= dnsCacheMaxEntries {
		c.evictLocked()
	}
	c.entries[host] = entry
}

func (c *dnsCache) evictLocked() {
	now := c.now()
	for host, entry := range c.entries {
		if !now.Before(entry.expires) {
			delete(c.entries, host)
		}
	}
	if len(c.entries) < dnsCacheMaxEntries {
		return
	}
	for host := range c.entries {
		delete(c.entries, host)
		if len(c.entries) < dnsCacheMaxEntries/2 {
			return
		}
	}
}
