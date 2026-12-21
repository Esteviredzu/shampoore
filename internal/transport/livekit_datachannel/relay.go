package livekit_datachannel

import (
	"bytes"
	_ "embed"
	"fmt"
	"io/fs"
	"net"
	"strings"
	"text/template"

	"github.com/Esteviredzu/shampoore/decoys"
	"github.com/Esteviredzu/shampoore/internal/capability"
)

//go:embed relay_compose.yml.tmpl
var relayComposeTemplate string

//go:embed livekit.yaml.tmpl
var livekitTemplate string

type relayProvider struct{}

func (relayProvider) RelayUpstream() string { return "livekit:7880" }

func (relayProvider) RelaySecrets() []string {
	return []string{"livekit_api_key", "livekit_api_secret"}
}

func (relayProvider) RelayPortSpan() int        { return 4 }
func (relayProvider) RelaySignalPortIndex() int { return 0 }

func (relayProvider) RelayPinnedPorts() map[int]int {
	return map[int]int{turnTLSPortSlot: defaultTURNTLSPort}
}

const (
	turnTLSPortSlot = 3

	defaultTURNTLSPort = 5349
)

func (relayProvider) SupportsDecoy() bool { return true }

func (relayProvider) DefaultDecoy() fs.FS { return decoys.Site("livekit") }

func (relayProvider) RelayAsset(ctx capability.RelayContext) (capability.RelayAsset, error) {
	apiKey := strings.TrimSpace(ctx.Secrets["livekit_api_key"])
	apiSecret := strings.TrimSpace(ctx.Secrets["livekit_api_secret"])
	if apiKey == "" || apiSecret == "" {
		return capability.RelayAsset{}, fmt.Errorf("livekit: livekit_api_key and livekit_api_secret are required")
	}
	name := strings.TrimSpace(ctx.ServiceName)
	if name == "" {
		name = "livekit"
	}
	ports := make([]int, 0, 4)
	for _, port := range ctx.Ports {
		if port > 0 {
			ports = append(ports, port)
		}
	}
	if len(ports) < 4 {
		ports = []int{7880, 7881, 7882, defaultTURNTLSPort}
	}

	turnDomain := turnDomainFor(strings.TrimSpace(ctx.Domain))
	configFile := "livekit-" + name + ".yaml"
	relayStart, relayEnd := relayPortBlock(ports[3], ports[2])
	compose, err := renderTemplate("livekit-relay", relayComposeTemplate, struct {
		Name       string
		ConfigFile string
		LocalRelay bool
		Ports      []int
		TurnDomain string
	}{
		Name:       name,
		ConfigFile: configFile,
		LocalRelay: ctx.LocalRelay,
		Ports:      ports,
		TurnDomain: turnDomain,
	})
	if err != nil {
		return capability.RelayAsset{}, err
	}
	config, err := renderTemplate("livekit-config", livekitTemplate, struct {
		APIKey          string
		APISecret       string
		Ports           []int
		TurnDomain      string
		NodeIP          string
		RelayRangeStart int
		RelayRangeEnd   int
	}{
		APIKey:          apiKey,
		APISecret:       apiSecret,
		Ports:           ports,
		TurnDomain:      turnDomain,
		NodeIP:          nodeIPFor(turnDomain),
		RelayRangeStart: relayStart,
		RelayRangeEnd:   relayEnd,
	})
	if err != nil {
		return capability.RelayAsset{}, err
	}
	return capability.RelayAsset{
		Name: name,

		Upstream:      "127.0.0.1:" + fmt.Sprint(ports[0]),
		LocalUpstream: fmt.Sprintf("127.0.0.1:%d", ports[0]),
		Compose:       compose,
		Files: []capability.Asset{{
			Name: configFile,
			Mode: 0o600,
			Data: config,
		}},
		HTTP: &capability.RelayHTTPGuard{
			DecoyDir:    name,
			PassPaths:   []string{"/rtc", "/rtc/*", "/twirp/*"},
			BlockPaths:  []string{"/rtc/validate", "/rtc/v1/validate"},
			SanitizeIPs: true,
			ETag:        "kakaocalls-1",
		},
	}, nil
}

func relayPortBlock(turnTLSPort, udpPort int) (start, end int) {
	const blockSize = 200
	const poolStart = 30000
	const poolEnd = 40000

	var candidates []int
	if turnTLSPort > defaultTURNTLSPort {
		if offset := (turnTLSPort - defaultTURNTLSPort) * blockSize; offset > 0 {
			candidates = append(candidates, poolStart+offset)
		}
	}
	for base := poolStart; base+blockSize-1 <= poolEnd; base += blockSize {
		candidates = append(candidates, base)
	}
	for _, base := range candidates {
		if base+blockSize-1 > 65535 {
			continue
		}

		if udpPort >= base && udpPort <= base+blockSize-1 {
			continue
		}
		return base, base + blockSize - 1
	}

	return poolStart, poolStart + blockSize - 1
}

func nodeIPFor(host string) string {
	host = strings.Trim(strings.TrimSpace(host), "[]")
	ip := net.ParseIP(host)
	if ip == nil {
		return ""
	}
	return ip.String()
}

func turnDomainFor(domain string) string {
	domain = strings.TrimSpace(domain)
	if domain == "" {
		return "localhost"
	}

	if host, _, err := net.SplitHostPort(domain); err == nil && host != "" {
		domain = host
	}
	domain = strings.Trim(domain, "[]")
	if net.ParseIP(domain) != nil {
		return domain
	}
	return strings.ToLower(domain)
}

func renderTemplate(name, source string, data any) ([]byte, error) {
	tmpl, err := template.New(name).Parse(source)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
