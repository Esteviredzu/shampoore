//go:build linux && !android

package runtime

import (
	"net"
	"testing"
)

func dnsBypassHosts(t *testing.T, intercept, policy bool) []string {
	t.Helper()
	m := &routeManager{
		cfg: TUNConfig{
			DNSServers:   []string{"1.1.1.1:53"},
			InterceptDNS: intercept,
		},
		resolver: &net.Resolver{},
	}
	m.policy = policy

	return m.resolveBypass()
}

func TestResolversStayInTunWhenIntercepted(t *testing.T) {
	got := dnsBypassHosts(t, true, true)
	for _, ip := range got {
		if ip == "1.1.1.1" {
			t.Fatalf("intercepted resolver was bypassed: %v", got)
		}
	}
}

func TestResolversAreBypassedWithoutInterception(t *testing.T) {
	got := dnsBypassHosts(t, false, true)
	found := false
	for _, ip := range got {
		if ip == "1.1.1.1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("resolver was not bypassed: %v", got)
	}
}

func TestResolversAreBypassedInLegacyMode(t *testing.T) {
	got := dnsBypassHosts(t, true, false)
	found := false
	for _, ip := range got {
		if ip == "1.1.1.1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("legacy mode must bypass the resolver: %v", got)
	}
}
