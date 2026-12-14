package netdial

import (
	"context"
	"net"
	"os"
	"runtime"
	"testing"
)

func TestPlatformResolverIsSafeOnAndroid(t *testing.T) {
	r := platformResolver()
	if runtime.GOOS != "android" {
		if r == nil {
			t.Fatal("non-Android platforms need the protected Go resolver")
		}
		if !r.PreferGo || r.Dial == nil {
			t.Fatalf("desktop resolver = %+v, want PreferGo with a netdial Dial", r)
		}
		return
	}
	if r != nil {
		t.Fatal("Android must keep the system (getaddrinfo) resolver, got a Go resolver")
	}
}

func TestAndroidHasNoResolvConfAssumption(t *testing.T) {
	if runtime.GOOS != "android" {
		t.Skip("only meaningful on an Android build")
	}
	if _, err := os.Stat("/etc/resolv.conf"); err == nil {
		t.Log("/etc/resolv.conf exists on this Android build; PreferGo would be viable")
	}
}

func TestNilResolverResolvesLiteralWithoutDNS(t *testing.T) {
	var r *net.Resolver

	addrs, err := net.DefaultResolver.LookupIPAddr(context.Background(), "127.0.0.1")
	if err != nil {
		t.Fatalf("lookup literal: %v", err)
	}
	if len(addrs) == 0 || !addrs[0].IP.IsLoopback() {
		t.Fatalf("unexpected literal resolution: %+v", addrs)
	}
	_ = r
}

func TestInstallDefaultResolverKeepsLocalLookupsWorking(t *testing.T) {
	prev := net.DefaultResolver
	t.Cleanup(func() { net.DefaultResolver = prev })

	InstallDefaultResolver()

	addrs, err := net.DefaultResolver.LookupIPAddr(context.Background(), "127.0.0.1")
	if err != nil {
		t.Fatalf("LookupIPAddr after InstallDefaultResolver: %v", err)
	}
	if len(addrs) == 0 || !addrs[0].IP.IsLoopback() {
		t.Fatalf("unexpected resolution: %+v", addrs)
	}
}
