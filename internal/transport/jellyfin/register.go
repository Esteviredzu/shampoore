package jellyfin

import (
	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/transport/httpstream"
	"github.com/Esteviredzu/shampoore/internal/transport/mimic"
)

const (
	secretKey           = "jellyfin_secret"
	defaultUpstreamURL  = "http://jellyfin:8096"
	defaultListen       = "0.0.0.0:8097"
	defaultBrokerListen = ":8097"
)

func init() {
	if err := app.RegisterEngine(app.EngineDescriptor{
		Kind:        "shttps",
		DisplayName: "Secure HTTPS stream",
		Description: "Long-lived HTTP request pair (downlink stream + uplink POST) mimicking web traffic",
	}); err != nil {
		panic(err)
	}
	if err := mimic.Register(spec()); err != nil {
		panic(err)
	}
}

func spec() mimic.Spec {
	return mimic.Spec{
		Kind:        "jellyfin",
		DisplayName: "Jellyfin",
		Description: "Jellyfin-shaped HTTP/2 media stream transport",
		Engine:      "shttps",

		SecretKey:   secretKey,
		SecretField: "secret",
		SecretLabel: "Jellyfin Session Secret",

		DomainField:   "url",
		DefaultScheme: "https",

		Profile:             profileFor(""),
		Fallback:            newFallbackHandler,
		DefaultUpstreamURL:  defaultUpstreamURL,
		DefaultBrokerListen: defaultBrokerListen,
		SidecarUpstream:     "http://%s:8096",

		RelayUpstream:        "jellyfin-broker:8097",
		RelayUpstreamPattern: "%s-broker:8097",
		RelayPortSpan:        2,
		RelaySignalPortIndex: 1,
		RelayCompose:         relayComposeTemplate,
		SupportsDecoy:        false,

		ExtraFields: []app.Field{},
		Defaults: app.Values{
			"mux_flush_ms":        20,
			"mux_flush_threshold": 12000,
		},
	}
}

const SecretKey = secretKey

func RelaySecretSpec() capability.SecretSpec {
	return capability.SecretSpec{
		Key:       secretKey,
		Label:     "Jellyfin Session Secret",
		Generator: capability.SecretGenerator{Kind: "hex", Bytes: 32},
		Aliases:   []string{"secret"},
		Editable:  true,
	}
}

func Profile(utls string) httpstream.MimicProfile { return profileFor(utls) }
