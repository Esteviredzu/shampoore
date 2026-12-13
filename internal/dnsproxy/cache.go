package dnsproxy

import (
	"net/netip"
	"sync"
	"time"
)

type entry struct {
	addrs   []netip.Addr
	expires time.Time
}

type cache struct {
	mu sync.Mutex

	byName map[string]entry

	byAddr map[netip.Addr]nameEntry

	names map[netip.Addr]string

	now func() time.Time
}

type nameEntry struct {
	host    string
	expires time.Time
}

func newCache() *cache {
	return &cache{
		byName: make(map[string]entry),
		byAddr: make(map[netip.Addr]nameEntry),
		names:  make(map[netip.Addr]string),
		now:    time.Now,
	}
}

func (c *cache) put(host string, addr netip.Addr, ttl time.Duration) {
	if c == nil || host == "" || !addr.IsValid() {
		return
	}
	ttl = clampTTL(ttl)
	now := c.now()

	c.mu.Lock()
	defer c.mu.Unlock()
	c.evictLocked(now)

	current := c.byName[host]

	merged := make([]netip.Addr, 0, len(current.addrs)+1)
	for _, existing := range current.addrs {
		if existing.Is4() == addr.Is4() {
			continue
		}
		merged = append(merged, existing)
	}
	merged = append(merged, addr)
	c.byName[host] = entry{addrs: merged, expires: now.Add(ttl)}
	c.byAddr[addr] = nameEntry{host: host, expires: now.Add(ttl)}
}

func (c *cache) putName(host string) {
	if c == nil || host == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.evictLocked(now)
	if _, ok := c.byName[host]; !ok {
		c.byName[host] = entry{expires: now.Add(defaultTTL)}
	}
}

func (c *cache) addrsFor(host string) ([]netip.Addr, bool) {
	if c == nil || host == "" {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	item, ok := c.byName[host]
	if !ok {
		return nil, false
	}
	if c.now().After(item.expires) {
		delete(c.byName, host)
		return nil, false
	}
	if len(item.addrs) == 0 {
		return nil, true
	}
	return append([]netip.Addr(nil), item.addrs...), true
}

func (c *cache) nameFor(addr netip.Addr) (string, bool) {
	if c == nil || !addr.IsValid() {
		return "", false
	}
	addr = addr.Unmap()
	c.mu.Lock()
	defer c.mu.Unlock()
	item, ok := c.byAddr[addr]
	if !ok {
		return "", false
	}
	if c.now().After(item.expires) {
		delete(c.byAddr, addr)
		return "", false
	}
	return item.host, true
}

func (c *cache) evictLocked(now time.Time) {
	if len(c.byName) < cacheMaxHosts && len(c.byAddr) < cacheMaxHosts {
		return
	}
	for host, item := range c.byName {
		if now.After(item.expires) {
			delete(c.byName, host)
		}
	}
	for addr, item := range c.byAddr {
		if now.After(item.expires) {
			delete(c.byAddr, addr)
		}
	}

	for host := range c.byName {
		if len(c.byName) < cacheMaxHosts {
			break
		}
		delete(c.byName, host)
	}
	for addr := range c.byAddr {
		if len(c.byAddr) < cacheMaxHosts {
			break
		}
		delete(c.byAddr, addr)
	}
}

func clampTTL(ttl time.Duration) time.Duration {
	if ttl < minCacheTTL {
		return minCacheTTL
	}
	if ttl > maxCacheTTL {
		return maxCacheTTL
	}
	return ttl
}
