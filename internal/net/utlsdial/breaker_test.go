package utlsdial

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func compressBreaker(t *testing.T) {
	t.Helper()
	prevThreshold := endpointCoolThreshold
	prevFor, prevMax := endpointCoolFor, endpointCoolForMax
	prevTTL := endpointStateTTL
	prevSlots := handshakePerEndpoint
	endpointCoolThreshold = 2
	endpointCoolFor = 50 * time.Millisecond
	endpointCoolForMax = 100 * time.Millisecond
	endpointStateTTL = 2 * time.Second
	handshakePerEndpoint = 1
	t.Cleanup(func() {
		endpointCoolThreshold = prevThreshold
		endpointCoolFor, endpointCoolForMax = prevFor, prevMax
		endpointStateTTL = prevTTL
		handshakePerEndpoint = prevSlots
		resetEndpointBreakerForTest()
		resetHandshakeFailuresForTest()
	})
}

func TestBreakerIsSharedAcrossSubdomainsOfOneIP(t *testing.T) {
	compressBreaker(t)
	resetEndpointBreakerForTest()

	const endpoint = "203.0.113.10:443"
	first := endpointBreakers.noteFailure("media-a.example.test", endpoint)
	if first != 0 {
		t.Fatalf("the first timeout already opened the breaker (%s)", first)
	}

	cool := endpointBreakers.noteFailure("media-b.example.test", endpoint)
	if cool <= 0 {
		t.Fatal("the second timeout to the same ip:port did not open the breaker")
	}

	exclude, wait := endpointBreakers.plan("media-c.example.test", "media-c.example.test:443")
	if !exclude[endpoint] {
		t.Fatalf("the cooling endpoint was not excluded from a sibling subdomain: %v", exclude)
	}
	if wait != 0 {
		t.Fatalf("an unknown host reported a full cooldown (%s) instead of an exclusion", wait)
	}
}

func TestBreakerForgetsAfterASuccessfulHandshake(t *testing.T) {
	compressBreaker(t)
	resetEndpointBreakerForTest()

	const endpoint = "203.0.113.11:443"
	endpointBreakers.noteFailure("media.example.test", endpoint)
	endpointBreakers.noteFailure("media.example.test", endpoint)
	if _, wait := endpointBreakers.plan("media.example.test", "media.example.test:443"); wait <= 0 {
		t.Fatal("the breaker did not open after repeated timeouts")
	}

	endpointBreakers.forget(endpoint)
	if exclude, wait := endpointBreakers.plan("media.example.test", "media.example.test:443"); exclude[endpoint] || wait != 0 {
		t.Fatalf("a healthy endpoint is still restricted: exclude=%v wait=%s", exclude, wait)
	}
}

func TestBreakerFailsFastWhenEveryAddressCools(t *testing.T) {
	compressBreaker(t)
	resetEndpointBreakerForTest()

	const host = "media.example.test"
	for _, ep := range []string{"203.0.113.20:443", "203.0.113.21:443"} {
		endpointBreakers.noteFailure(host, ep)
		endpointBreakers.noteFailure(host, ep)
	}
	exclude, wait := endpointBreakers.plan(host, host+":443")
	if len(exclude) != 2 {
		t.Fatalf("excluded endpoints = %v, want both addresses", exclude)
	}
	if wait <= 0 {
		t.Fatal("a fully cooling host did not report a fast-fail window")
	}
}

func TestBreakerCooldownGrowsAndCaps(t *testing.T) {
	compressBreaker(t)
	resetEndpointBreakerForTest()

	const endpoint = "203.0.113.30:443"
	endpointBreakers.noteFailure("media.example.test", endpoint)
	first := endpointBreakers.noteFailure("media.example.test", endpoint)
	if first != endpointCoolFor {
		t.Fatalf("first cooldown = %s, want %s", first, endpointCoolFor)
	}
	for i := 0; i < 10; i++ {
		cool := endpointBreakers.noteFailure("media.example.test", endpoint)
		if cool > endpointCoolForMax {
			t.Fatalf("cooldown = %s, want <= %s", cool, endpointCoolForMax)
		}
	}
}

func TestHandshakeSemaphoreAdmitsOneAtATime(t *testing.T) {
	compressBreaker(t)

	var active atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	const endpoint = "198.51.100.5:443"

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, err := handshakeSlots.acquire(context.Background(), endpoint)
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			if n := active.Add(1); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(3 * time.Millisecond)
			active.Add(-1)
			release()
		}()
	}
	wg.Wait()

	if peak.Load() != 1 {
		t.Fatalf("peak concurrent handshakes per endpoint = %d, want 1", peak.Load())
	}
}

func TestHandshakeSemaphoreHonoursContext(t *testing.T) {
	compressBreaker(t)
	const endpoint = "198.51.100.6:443"

	hold, err := handshakeSlots.acquire(context.Background(), endpoint)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer hold()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := handshakeSlots.acquire(ctx, endpoint); err == nil {
		t.Fatal("a wedged endpoint admitted a second handshake")
	}

	hold()
	next, err := handshakeSlots.acquire(context.Background(), endpoint)
	if err != nil {
		t.Fatalf("acquire after cancel: %v", err)
	}
	next()
}

func TestResetEndpointBreakerClearsCooldowns(t *testing.T) {
	compressBreaker(t)
	resetEndpointBreakerForTest()

	const host = "media.example.test"
	const endpoint = "203.0.113.40:443"
	endpointBreakers.noteFailure(host, endpoint)
	endpointBreakers.noteFailure(host, endpoint)
	if _, wait := endpointBreakers.plan(host, host+":443"); wait <= 0 {
		t.Fatal("the breaker did not open")
	}

	ResetEndpointBreaker()
	if exclude, wait := endpointBreakers.plan(host, host+":443"); len(exclude) != 0 || wait != 0 {
		t.Fatalf("the cooldown survived a network change: exclude=%v wait=%s", exclude, wait)
	}
}

func TestDialFailsFastWhileTheEndpointCools(t *testing.T) {
	compressBreaker(t)
	resetEndpointBreakerForTest()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	addr := ln.Addr().String()
	endpointBreakers.noteFailure("127.0.0.1", addr)
	endpointBreakers.noteFailure("127.0.0.1", addr)

	begin := time.Now()
	_, err = DialContextFP(context.Background(), "tcp", addr, "media.example.test", HTTP1ALPN, Resolve(ProfileChrome))
	elapsed := time.Since(begin)
	if err == nil {
		t.Fatal("a cooling endpoint completed a handshake")
	}
	if elapsed > 40*time.Millisecond {
		t.Fatalf("the cooling endpoint still cost %s: the dial was not fast-failed", elapsed)
	}
}

func TestHealthyEndpointIsNotSerialized(t *testing.T) {
	compressBreaker(t)
	resetEndpointBreakerForTest()

	const endpoint = "198.51.100.7:443"
	endpointBreakers.forget(endpoint)
	if !endpointBreakers.healthy(endpoint) {
		t.Fatal("a just-proven endpoint is not marked healthy")
	}

	var active atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !endpointBreakers.healthy(endpoint) {
				release, err := handshakeSlots.acquire(context.Background(), endpoint)
				if err != nil {
					return
				}
				defer release()
			}
			if n := active.Add(1); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(5 * time.Millisecond)
			active.Add(-1)
		}()
	}
	wg.Wait()
	if peak.Load() < 2 {
		t.Fatalf("a healthy endpoint serialized its handshakes (peak=%d)", peak.Load())
	}

	prevTTL := endpointProvenTTL
	endpointProvenTTL = time.Millisecond
	t.Cleanup(func() { endpointProvenTTL = prevTTL })
	time.Sleep(5 * time.Millisecond)
	if endpointBreakers.healthy(endpoint) {
		t.Fatal("an aged proof still marks the endpoint healthy")
	}
}
