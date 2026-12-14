package livekit_datachannel

import (
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/capability"
)

func relayTestSecrets() map[string]string {
	return map[string]string{
		"livekit_api_key":    "relay-key",
		"livekit_api_secret": "relay-secret",
	}
}

func TestRelayAssetPinsTURNTLSToIANAPort(t *testing.T) {
	asset, err := relayProvider{}.RelayAsset(capability.RelayContext{
		Domain:      "lk.example.com",
		ServiceName: "livekit-a",
		Secrets:     relayTestSecrets(),
		Ports:       []int{7880, 7881, 7882, 5349},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}

	var config, compose string
	for _, file := range asset.Files {
		switch {
		case strings.HasSuffix(file.Name, ".yaml"):
			config = string(file.Data)
		}
	}
	compose = string(asset.Compose)

	if !strings.Contains(config, "tls_port: 5349") {
		t.Fatalf("livekit config does not pin turn.tls_port to 5349:\n%s", config)
	}
	if !strings.Contains(compose, `"5349:5349"`) {
		t.Fatalf("compose does not publish 5349:5349:\n%s", compose)
	}
	if strings.Contains(compose, "7883") {
		t.Fatalf("compose still references the old 7883 TURN port:\n%s", compose)
	}
}

func TestRelayPortLayout(t *testing.T) {
	provider := relayProvider{}
	if got := provider.RelayPortSpan(); got != 4 {
		t.Fatalf("RelayPortSpan = %d, want 4", got)
	}
	if got := provider.RelaySignalPortIndex(); got != 0 {
		t.Fatalf("RelaySignalPortIndex = %d, want 0", got)
	}
	pinned := provider.RelayPinnedPorts()
	if len(pinned) != 1 {
		t.Fatalf("RelayPinnedPorts = %v, want exactly the TURN/TLS slot", pinned)
	}
	if got := pinned[turnTLSPortSlot]; got != defaultTURNTLSPort {
		t.Fatalf("pinned TURN/TLS port = %d, want %d", got, defaultTURNTLSPort)
	}
	if defaultTURNTLSPort != 5349 {
		t.Fatalf("defaultTURNTLSPort = %d, want the IANA 5349", defaultTURNTLSPort)
	}
}

func TestRelayAssetDefaultPortsUse5349(t *testing.T) {
	asset, err := relayProvider{}.RelayAsset(capability.RelayContext{
		Domain:      "lk.example.com",
		ServiceName: "livekit",
		Secrets:     relayTestSecrets(),
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}
	for _, file := range asset.Files {
		if strings.HasSuffix(file.Name, ".yaml") {
			if !strings.Contains(string(file.Data), "tls_port: 5349") {
				t.Fatalf("default livekit config does not use 5349:\n%s", file.Data)
			}
		}
	}
}
