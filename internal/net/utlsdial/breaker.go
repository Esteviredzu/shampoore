package utlsdial

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"
)

var ErrEndpointCoolingDown = errors.New("utlsdial: endpoint is cooling down after tls handshake timeouts")

var (
	endpointCoolThreshold = 2

	endpointCoolFor    = 60 * time.Second
	endpointCoolForMax = 120 * time.Second

	endpointStateTTL = 5 * time.Minute

	handshakePerEndpoint = 1

	endpointProvenTTL = 2 * time.Minute
)

type endpointState struct {
	failures  int
	coolUntil time.Time
	lastSeen  time.Time

	provenAt time.Time
}

type endpointBreaker struct {
	mu      sync.Mutex
	byAddr  map[string]*endpointState
	hostIPs map[string]map[string]struct{}
}

var endpointBreakers = &endpointBreaker{}

func (b *endpointBreaker) plan(host string, addr string) (exclude map[string]bool, coolFor time.Duration) {
	if b == nil {
		return nil, 0
	}
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()

	for key, st := range b.byAddr {
		if now.Sub(st.lastSeen) > endpointStateTTL {
			delete(b.byAddr, key)
		}
	}
	if len(b.byAddr) == 0 {
		if len(b.hostIPs) > 0 {
			delete(b.hostIPs, host)
		}
		return nil, 0
	}

	exclude = make(map[string]bool)
	for key, st := range b.byAddr {
		if now.Before(st.coolUntil) {
			exclude[key] = true
		}
	}
	if len(exclude) == 0 {
		return nil, 0
	}

	known := b.hostIPs[host]
	if len(known) == 0 {

		return exclude, 0
	}

	var wait time.Duration
	for candidate := range known {
		st := b.byAddr[candidate]
		if st == nil || !now.Before(st.coolUntil) {
			return exclude, 0
		}
		if remaining := st.coolUntil.Sub(now); remaining > wait {
			wait = remaining
		}
	}
	if wait <= 0 {
		wait = endpointCoolFor
	}
	_ = addr
	return exclude, wait
}

func (b *endpointBreaker) noteFailure(host string, remoteAddr string) time.Duration {
	if b == nil || remoteAddr == "" {
		return 0
	}
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.byAddr == nil {
		b.byAddr = map[string]*endpointState{}
	}
	st := b.byAddr[remoteAddr]
	if st == nil || now.Sub(st.lastSeen) > endpointStateTTL {
		st = &endpointState{}
		b.byAddr[remoteAddr] = st
	}
	st.failures++
	st.lastSeen = now
	if host != "" {
		if b.hostIPs == nil {
			b.hostIPs = map[string]map[string]struct{}{}
		}
		seen := b.hostIPs[host]
		if seen == nil {
			seen = map[string]struct{}{}
			b.hostIPs[host] = seen
		}
		seen[remoteAddr] = struct{}{}
	}
	if st.failures < endpointCoolThreshold {
		return 0
	}
	delay := endpointCoolFor
	for i := endpointCoolThreshold; i < st.failures && delay < endpointCoolForMax; i++ {
		delay *= 2
		if delay > endpointCoolForMax {
			delay = endpointCoolForMax
		}
	}
	st.coolUntil = now.Add(delay)
	return delay
}

func (b *endpointBreaker) forget(remoteAddr string) {
	if b == nil || remoteAddr == "" {
		return
	}
	now := time.Now()
	b.mu.Lock()
	if b.byAddr == nil {
		b.byAddr = map[string]*endpointState{}
	}
	st := b.byAddr[remoteAddr]
	if st == nil {
		st = &endpointState{}
		b.byAddr[remoteAddr] = st
	}
	st.failures = 0
	st.coolUntil = time.Time{}
	st.lastSeen = now
	st.provenAt = now
	b.mu.Unlock()
}

func (b *endpointBreaker) healthy(remoteAddr string) bool {
	if b == nil || remoteAddr == "" {
		return false
	}
	if endpointProvenTTL <= 0 {
		return false
	}
	now := time.Now()
	b.mu.Lock()
	st := b.byAddr[remoteAddr]
	var proven time.Time
	if st != nil {
		proven = st.provenAt
	}
	b.mu.Unlock()
	return !proven.IsZero() && now.Sub(proven) < endpointProvenTTL
}

func (b *endpointBreaker) resetAll() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.byAddr = map[string]*endpointState{}
	b.hostIPs = map[string]map[string]struct{}{}
	b.mu.Unlock()
}

func resetEndpointBreakerForTest() { endpointBreakers.resetAll() }

func ResetEndpointBreaker() { endpointBreakers.resetAll() }

type endpointSlots struct {
	mu    sync.Mutex
	slots map[string]*endpointSlot
}

type endpointSlot struct {
	ch   chan struct{}
	refs int
}

var handshakeSlots = &endpointSlots{}

func (s *endpointSlots) acquire(ctx context.Context, key string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.slots == nil {
		s.slots = make(map[string]*endpointSlot)
	}
	slot := s.slots[key]
	if slot == nil {
		limit := handshakePerEndpoint
		if limit <= 0 {
			limit = 1
		}
		slot = &endpointSlot{ch: make(chan struct{}, limit)}
		s.slots[key] = slot
	}
	slot.refs++
	s.mu.Unlock()

	select {
	case slot.ch <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() {
				<-slot.ch
				s.release(key, slot)
			})
		}, nil
	case <-ctx.Done():
		s.release(key, slot)
		return nil, ctx.Err()
	}
}

func (s *endpointSlots) release(key string, slot *endpointSlot) {
	s.mu.Lock()
	slot.refs--
	if slot.refs <= 0 {
		delete(s.slots, key)
	}
	s.mu.Unlock()
}

func handshakeEndpointKey(raw net.Conn) string {
	if raw == nil {
		return ""
	}
	if addr := raw.RemoteAddr(); addr != nil {
		return addr.String()
	}
	return ""
}
