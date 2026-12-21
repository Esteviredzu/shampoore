package provisioner

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"gopkg.in/yaml.v3"
)

func livekitRelayFiles(t *testing.T, domain string, local bool) map[string]File {
	t.Helper()
	relayNode := panelstore.Node{
		ID: 4, Name: "relay", IsRelay: true, NodeSecret: "relay-secret",
		GeneratedSecrets: secretsFor("relay"),
	}
	exit := panelstore.Node{
		ID: 5, Name: "exit", IsExit: true, NodeSecret: "exit-secret",
		GeneratedSecrets: secretsFor("exit"),
	}
	nodes := []panelstore.Node{relayNode, exit}
	route := panelstore.Route{
		ID: 12, Name: "livekit", RelayNodeID: relayNode.ID, ExitNodeID: exit.ID,
		TransportType: TransportLiveKit,
		Transport: json.RawMessage(`{"signal_url":"` + domain + `","room":"room-1",` +
			`"api_key":"relay-key","api_secret":"relay-secret","livekit_api_key":"relay-key","livekit_api_secret":"relay-secret"}`),
		UserID: "route-12", Enabled: true,
	}
	result, err := RenderRelayPlan(relayNode, RenderOptions{
		Routes: []panelstore.Route{route}, Nodes: nodes, LocalRelay: local,
	})
	if err != nil {
		t.Fatalf("render relay: %v", err)
	}
	return fileMap(result.Files)
}

func TestLiveKitRelayConfigIsValidYAML(t *testing.T) {
	files := livekitRelayFiles(t, "https://lk.example.com", false)
	yamlFile, ok := files["livekit-relay-route-12.yaml"]
	if !ok {
		t.Fatalf("livekit config is missing: %v", files)
	}

	var cfg struct {
		Port          uint32   `yaml:"port"`
		BindAddresses []string `yaml:"bind_addresses"`
		RTC           struct {
			TCPPort       int    `yaml:"tcp_port"`
			UDPPort       int    `yaml:"udp_port"`
			UseExternalIP *bool  `yaml:"use_external_ip"`
			NodeIP        string `yaml:"node_ip"`
		} `yaml:"rtc"`
		TURN struct {
			Enabled         bool   `yaml:"enabled"`
			Domain          string `yaml:"domain"`
			TLSPort         int    `yaml:"tls_port"`
			UDPPort         int    `yaml:"udp_port"`
			CertFile        string `yaml:"cert_file"`
			KeyFile         string `yaml:"key_file"`
			RelayRangeStart int    `yaml:"relay_range_start"`
			RelayRangeEnd   int    `yaml:"relay_range_end"`
		} `yaml:"turn"`
		Keys map[string]string `yaml:"keys"`
	}
	if err := yaml.Unmarshal(yamlFile.Data, &cfg); err != nil {
		t.Fatalf("livekit config is not valid YAML: %v\n%s", err, yamlFile.Data)
	}

	if cfg.Port != 7880 || cfg.RTC.TCPPort != 7881 || cfg.RTC.UDPPort != 7882 {
		t.Fatalf("signalling/rtc ports = %d/%d/%d", cfg.Port, cfg.RTC.TCPPort, cfg.RTC.UDPPort)
	}

	if cfg.RTC.UseExternalIP == nil || !*cfg.RTC.UseExternalIP {
		t.Fatalf("rtc.use_external_ip = %v, want an explicit true for a domain route", cfg.RTC.UseExternalIP)
	}
	if len(cfg.BindAddresses) != 1 || cfg.BindAddresses[0] != "127.0.0.1" {
		t.Fatalf("bind_addresses = %v, want [127.0.0.1]", cfg.BindAddresses)
	}
	if !cfg.TURN.Enabled {
		t.Fatal("TURN is not enabled")
	}
	if cfg.TURN.TLSPort != 5349 {
		t.Fatalf("turn.tls_port = %d, want the IANA TURNS port 5349", cfg.TURN.TLSPort)
	}
	if cfg.TURN.Domain != "lk.example.com" {
		t.Fatalf("turn.domain = %q, want the signal host", cfg.TURN.Domain)
	}

	if cfg.TURN.UDPPort != 0 {
		t.Fatalf("turn.udp_port = %d, want it disabled", cfg.TURN.UDPPort)
	}

	if cfg.TURN.CertFile != "" || cfg.TURN.KeyFile != "" {
		t.Fatalf("turn cert paths are hardcoded: %q/%q", cfg.TURN.CertFile, cfg.TURN.KeyFile)
	}
	if cfg.TURN.RelayRangeEnd <= cfg.TURN.RelayRangeStart {
		t.Fatalf("turn relay range = %d..%d", cfg.TURN.RelayRangeStart, cfg.TURN.RelayRangeEnd)
	}
	if cfg.Keys["relay-key"] != "relay-secret" {
		t.Fatalf("livekit keys = %v", cfg.Keys)
	}
}

func TestLiveKitRelayComposeIsValidYAML(t *testing.T) {
	for _, local := range []bool{false, true} {
		name := "proxied"
		if local {
			name = "local"
		}
		t.Run(name, func(t *testing.T) {
			files := livekitRelayFiles(t, "https://lk.example.com", local)
			composeFile, ok := files["docker-compose.yml"]
			if !ok {
				t.Fatalf("compose is missing: %v", files)
			}

			var compose struct {
				Services map[string]struct {
					Image       string   `yaml:"image"`
					Ports       []string `yaml:"ports"`
					Volumes     []string `yaml:"volumes"`
					Entrypoi    []string `yaml:"entrypoint"`
					NetworkMode string   `yaml:"network_mode"`
				} `yaml:"services"`
				Volumes map[string]any `yaml:"volumes"`
			}
			if err := yaml.Unmarshal(composeFile.Data, &compose); err != nil {
				t.Fatalf("compose is not valid YAML: %v\n%s", err, composeFile.Data)
			}

			service, ok := compose.Services["relay-route-12"]
			if !ok {
				t.Fatalf("LiveKit service is missing: %v", compose.Services)
			}
			if service.Image != "livekit/livekit-server:latest" {
				t.Fatalf("image = %q", service.Image)
			}

			if service.NetworkMode != "host" {
				t.Fatalf("network_mode = %q, want host", service.NetworkMode)
			}
			if len(service.Ports) != 0 {
				t.Fatalf("host networking must not publish ports, got %v", service.Ports)
			}

			if !strings.Contains(strings.Join(service.Volumes, " "), "caddy_data:/turn-certs:ro") {
				t.Fatalf("LiveKit does not mount the Caddy data volume: %v", service.Volumes)
			}
			if _, ok := compose.Volumes["caddy_data"]; !ok {
				t.Fatalf("caddy_data volume is not declared: %v", compose.Volumes)
			}

			entry := strings.Join(service.Entrypoi, "\n")
			for _, want := range []string{
				"find /turn-certs",

				`-name "$$domain.crt"`,
				"LIVEKIT_TURN_CERT=",
				"LIVEKIT_TURN_KEY=",
				"LIVEKIT_TURN_ENABLED=false",
			} {
				if !strings.Contains(entry, want) {
					t.Fatalf("entrypoint is missing %q:\n%s", want, entry)
				}
			}

			if strings.Contains(entry, "LIVEKIT_TURN_CERT_FILE") ||
				strings.Contains(entry, "LIVEKIT_TURN_KEY_FILE") {
				t.Fatalf("entrypoint uses the unsupported *_FILE variables:\n%s", entry)
			}

			if hasUnguardedDollar(entry) {
				t.Fatalf("entrypoint has a `$` that docker compose would interpolate:\n%s", entry)
			}

			if strings.Contains(entry, "/turn-certs/certificates/") {
				t.Fatalf("entrypoint still hardcodes a Caddy issuer path:\n%s", entry)
			}
		})
	}
}

func TestLiveKitRelayTURNDomainFallsBackForIP(t *testing.T) {
	files := livekitRelayFiles(t, "https://203.0.113.9", false)
	yaml := string(files["livekit-relay-route-12.yaml"].Data)
	if !strings.Contains(yaml, "domain: 203.0.113.9") {
		t.Fatalf("turn domain is missing for an IP signal host:\n%s", yaml)
	}
}
