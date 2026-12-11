package jellyfin

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport/mimic"
)

func TestBrokerSidecarDeclaresOptions(t *testing.T) {
	sidecars := mimic.NewRelayProvider(spec()).RelaySidecars()
	if len(sidecars) != 1 {
		t.Fatalf("sidecars = %d, want the broker", len(sidecars))
	}
	sc := sidecars[0]
	if sc.Name != "jellyfin-broker" {
		t.Fatalf("sidecar name = %q", sc.Name)
	}
	want := map[string]bool{
		"jellyfin-listen":   false,
		"jellyfin-secret":   false,
		"jellyfin-upstream": false,
	}
	for _, opt := range sc.Options {
		if _, ok := want[opt]; !ok {
			t.Fatalf("unexpected sidecar option %q", opt)
		}
		want[opt] = true
	}
	for key, seen := range want {
		if !seen {
			t.Errorf("sidecar does not declare %q", key)
		}
	}
}

func TestBrokerSidecarDisabledWithoutListen(t *testing.T) {
	sc := mimic.NewRelayProvider(spec()).RelaySidecars()[0]
	env := capability.SidecarEnv{
		Get:    func(string) string { return "" },
		Logger: logging.New("test", false),
	}
	if sc.Enabled(env) {
		t.Fatal("sidecar must stay disabled without a listen address")
	}
}

func TestBrokerSidecarStartsAndStops(t *testing.T) {
	sc := mimic.NewRelayProvider(spec()).RelaySidecars()[0]
	values := map[string]string{
		"jellyfin-listen":   "127.0.0.1:0",
		"jellyfin-secret":   "sidecar-secret",
		"jellyfin-upstream": "http://127.0.0.1:8096",
	}
	env := capability.SidecarEnv{
		Get:    func(key string) string { return values[key] },
		Logger: logging.New("test", false),
	}
	if !sc.Enabled(env) {
		t.Fatal("sidecar must be enabled when a listen address is configured")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop, err := sc.Start(ctx, env)
	if err != nil {
		t.Fatalf("start sidecar: %v", err)
	}
	if stop == nil {
		t.Fatal("sidecar returned no stop function")
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	if err := stop(stopCtx); err != nil {
		t.Fatalf("stop sidecar: %v", err)
	}
}

func TestBrokerSidecarRequiresSecret(t *testing.T) {
	sc := mimic.NewRelayProvider(spec()).RelaySidecars()[0]
	values := map[string]string{"jellyfin-listen": "127.0.0.1:0"}
	env := capability.SidecarEnv{
		Get:    func(key string) string { return values[key] },
		Logger: logging.New("test", false),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop, err := sc.Start(ctx, env)
	if err == nil {
		if stop != nil {
			_ = stop(context.Background())
		}
		t.Fatal("sidecar started without a secret")
	}
	if !strings.Contains(err.Error(), "secret") {
		t.Fatalf("unexpected error: %v", err)
	}
}
