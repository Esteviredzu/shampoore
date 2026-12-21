package livekit_datachannel

import (
	"io/fs"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/capability"
	"gopkg.in/yaml.v3"
)

func TestRelayAssetUsesHostNetworking(t *testing.T) {
	asset, err := relayProvider{}.RelayAsset(capability.RelayContext{
		Domain:      "caller.example.com",
		ServiceName: "relay-route-1",
		Secrets:     relayTestSecrets(),
		Ports:       []int{7880, 7881, 7882, 5349},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}

	var compose struct {
		Services map[string]struct {
			NetworkMode string   `yaml:"network_mode"`
			Ports       []string `yaml:"ports"`
			CapAdd      []string `yaml:"cap_add"`
		} `yaml:"services"`
	}

	if err := yaml.Unmarshal([]byte("services:\n"+string(asset.Compose)), &compose); err != nil {
		t.Fatalf("compose is not valid YAML: %v\n%s", err, asset.Compose)
	}
	service, ok := compose.Services["relay-route-1"]
	if !ok {
		t.Fatalf("service is missing: %v", compose.Services)
	}

	if service.NetworkMode != "host" {
		t.Fatalf("network_mode = %q, want host", service.NetworkMode)
	}

	if len(service.Ports) != 0 {
		t.Fatalf("host networking must not publish ports, got %v", service.Ports)
	}
	if len(service.CapAdd) != 0 {
		t.Fatalf("host networking needs no extra capabilities, got %v", service.CapAdd)
	}
}

func TestRelayAssetReachesTheAPITroughLoopback(t *testing.T) {
	asset, err := relayProvider{}.RelayAsset(capability.RelayContext{
		Domain:      "caller.example.com",
		ServiceName: "relay-route-2",
		Secrets:     relayTestSecrets(),
		Ports:       []int{7880, 7881, 7882, 5349},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}

	if asset.Upstream != "127.0.0.1:7880" {
		t.Fatalf("upstream = %q, want the loopback API", asset.Upstream)
	}
	if asset.LocalUpstream != "127.0.0.1:7880" {
		t.Fatalf("local upstream = %q", asset.LocalUpstream)
	}
}

func TestLiveKitTemplatePinsNodeIPAndRoomLimits(t *testing.T) {
	asset, err := relayProvider{}.RelayAsset(capability.RelayContext{
		Domain:      "203.0.113.9",
		ServiceName: "relay-route-2",
		Secrets:     relayTestSecrets(),
		Ports:       []int{7880, 7881, 7882, 5349},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}
	var config string
	for _, file := range asset.Files {
		if strings.HasSuffix(file.Name, ".yaml") {
			config = string(file.Data)
		}
	}

	var cfg struct {
		Port          int      `yaml:"port"`
		BindAddresses []string `yaml:"bind_addresses"`
		RTC           struct {
			UseExternalIP      *bool  `yaml:"use_external_ip"`
			NodeIP             string `yaml:"node_ip"`
			EnableLoopbackCand bool   `yaml:"enable_loopback_candidate"`
		} `yaml:"rtc"`
		TURN struct {
			PerUserRelayAllocationLimit int `yaml:"per_user_relay_allocation_limit"`
		} `yaml:"turn"`
		Room struct {
			MaxParticipants int `yaml:"max_participants"`
		} `yaml:"room"`
	}
	if err := yaml.Unmarshal([]byte(config), &cfg); err != nil {
		t.Fatalf("config is not valid YAML: %v\n%s", err, config)
	}

	if len(cfg.BindAddresses) != 1 || cfg.BindAddresses[0] != "127.0.0.1" {
		t.Fatalf("bind_addresses = %v, want [127.0.0.1]", cfg.BindAddresses)
	}
	if cfg.RTC.UseExternalIP == nil || *cfg.RTC.UseExternalIP {
		t.Fatalf("rtc.use_external_ip = %v, want an explicit false for a literal address", cfg.RTC.UseExternalIP)
	}
	if cfg.RTC.NodeIP != "203.0.113.9" {
		t.Fatalf("rtc.node_ip = %q, want the literal route IP", cfg.RTC.NodeIP)
	}

	if cfg.RTC.EnableLoopbackCand {
		t.Fatal("rtc.enable_loopback_candidate must stay off: no loopback alias is used")
	}
	if cfg.Room.MaxParticipants != 2 {
		t.Fatalf("room.max_participants = %d, want 2", cfg.Room.MaxParticipants)
	}
	if cfg.TURN.PerUserRelayAllocationLimit != 6 {
		t.Fatalf("turn.per_user_relay_allocation_limit = %d, want 6", cfg.TURN.PerUserRelayAllocationLimit)
	}
}

func TestLiveKitTemplateDiscoversTheHostAddressForADomain(t *testing.T) {
	asset, err := relayProvider{}.RelayAsset(capability.RelayContext{
		Domain:      "caller.example.com",
		ServiceName: "relay-route-3",
		Secrets:     relayTestSecrets(),
		Ports:       []int{7880, 7881, 7882, 5349},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}
	var config string
	for _, file := range asset.Files {
		if strings.HasSuffix(file.Name, ".yaml") {
			config = string(file.Data)
		}
	}
	if strings.Contains(config, "node_ip:") {
		t.Fatalf("a domain route hardcoded node_ip:\n%s", config)
	}

	if !strings.Contains(config, "use_external_ip: true") {
		t.Fatalf("a domain route should let LiveKit discover the host address:\n%s", config)
	}
}

func TestLiveKitRelayRangeIsPerInstance(t *testing.T) {
	const span = 200
	first, err := relayProvider{}.RelayAsset(capability.RelayContext{
		Domain:      "caller.example.com",
		ServiceName: "relay-a",
		Secrets:     relayTestSecrets(),
		Ports:       []int{7880, 7881, 7882, 5349},
	})
	if err != nil {
		t.Fatalf("first relay asset: %v", err)
	}
	second, err := relayProvider{}.RelayAsset(capability.RelayContext{
		Domain:      "caller.example.com",
		ServiceName: "relay-b",
		Secrets:     relayTestSecrets(),
		Ports:       []int{7880, 7881, 7882, 5350},
	})
	if err != nil {
		t.Fatalf("second relay asset: %v", err)
	}

	rangeOf := func(asset capability.RelayAsset) (int, int) {
		t.Helper()
		var cfg struct {
			TURN struct {
				Start int `yaml:"relay_range_start"`
				End   int `yaml:"relay_range_end"`
			} `yaml:"turn"`
		}
		for _, file := range asset.Files {
			if !strings.HasSuffix(file.Name, ".yaml") {
				continue
			}
			if err := yaml.Unmarshal(file.Data, &cfg); err != nil {
				t.Fatalf("config is not valid YAML: %v\n%s", err, file.Data)
			}
		}
		return cfg.TURN.Start, cfg.TURN.End
	}

	aStart, aEnd := rangeOf(first)
	bStart, bEnd := rangeOf(second)
	if aEnd-aStart+1 != span {
		t.Fatalf("first relay range = %d..%d, want %d ports", aStart, aEnd, span)
	}

	if aStart <= bEnd && bStart <= aEnd {
		t.Fatalf("relay ranges overlap: %d..%d and %d..%d", aStart, aEnd, bStart, bEnd)
	}
}

func TestRelayPortBlockNeverCollidesWithTheUDPMux(t *testing.T) {
	start, end := relayPortBlock(5349, 7882)
	if 7882 >= start && 7882 <= end {
		t.Fatalf("relay range %d..%d contains the ICE/UDP mux port", start, end)
	}

	blocked, blockedEnd := relayPortBlock(5349, 30050)
	if 30050 >= blocked && 30050 <= blockedEnd {
		t.Fatalf("fallback range %d..%d still contains 30050", blocked, blockedEnd)
	}
}

func TestRelayAssetShipsAGuardAndABuiltInSite(t *testing.T) {
	asset, err := relayProvider{}.RelayAsset(capability.RelayContext{
		Domain:      "caller.example.com",
		ServiceName: "relay-route-4",
		Secrets:     relayTestSecrets(),
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}
	if asset.HTTP == nil {
		t.Fatal("the relay asset has no HTTP guard")
	}
	if !contains(asset.HTTP.PassPaths, "/rtc") || !contains(asset.HTTP.PassPaths, "/twirp/*") {
		t.Fatalf("pass paths = %v, want the signalling socket and the Twirp API", asset.HTTP.PassPaths)
	}
	if !contains(asset.HTTP.BlockPaths, "/rtc/validate") {
		t.Fatalf("block paths = %v, want the public validate probe", asset.HTTP.BlockPaths)
	}
	if !asset.HTTP.SanitizeIPs {
		t.Fatal("the guard does not sanitize forwarded client addresses")
	}
	if asset.HTTP.DecoyDir == "" {
		t.Fatal("the guard does not name a decoy directory")
	}
	provider := relayProvider{}
	if !provider.SupportsDecoy() {
		t.Fatal("the relay no longer advertises a decoy site")
	}
	site := provider.DefaultDecoy()
	if site == nil {
		t.Fatal("the relay has no built-in decoy site")
	}
	index, err := fs.ReadFile(site, "index.html")
	if err != nil {
		t.Fatalf("built-in site has no index.html: %v", err)
	}
	if !strings.Contains(string(index), "KakaoCalls") {
		t.Fatalf("built-in site is not the conferencing portal:\n%s", index)
	}
	for _, name := range []string{"styles.css", "app.js"} {
		if _, err := fs.ReadFile(site, name); err != nil {
			t.Fatalf("built-in site is missing %s: %v", name, err)
		}
	}
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func TestNodeIPForOnlyAcceptsLiterals(t *testing.T) {
	cases := map[string]string{
		"203.0.113.9":        "203.0.113.9",
		"[2001:db8::1]":      "2001:db8::1",
		"caller.example.com": "",
		"":                   "",
		" 198.51.100.7  ":    "198.51.100.7",
	}
	for raw, want := range cases {
		if got := nodeIPFor(raw); got != want {
			t.Fatalf("nodeIPFor(%q) = %q, want %q", raw, got, want)
		}
	}
}
