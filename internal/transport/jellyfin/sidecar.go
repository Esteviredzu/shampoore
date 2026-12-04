package jellyfin

import (
	"context"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/logging"
)

const (
	brokerListenKey   = "jellyfin-listen"
	brokerSecretKey   = "jellyfin-secret"
	brokerUpstreamKey = "jellyfin-upstream"

	brokerListenEnv   = "SHAMPOORE_RELAY_JELLYFIN_LISTEN"
	brokerSecretEnv   = "SHAMPOORE_RELAY_JELLYFIN_SECRET"
	brokerUpstreamEnv = "SHAMPOORE_RELAY_JELLYFIN_UPSTREAM"
)

func brokerSidecar() capability.RelaySidecar {
	return capability.RelaySidecar{
		Name:    "jellyfin-broker",
		Options: []string{brokerListenKey, brokerSecretKey, brokerUpstreamKey},
		Enabled: func(env capability.SidecarEnv) bool {
			return sidecarValue(env, brokerListenKey, brokerListenEnv) != ""
		},
		Start: startBrokerSidecar,
	}
}

func startBrokerSidecar(ctx context.Context, env capability.SidecarEnv) (capability.SidecarStop, error) {
	listen := sidecarValue(env, brokerListenKey, brokerListenEnv)
	if listen == "" {
		return nil, nil
	}
	upstream := sidecarValue(env, brokerUpstreamKey, brokerUpstreamEnv)
	if upstream == "" {
		upstream = defaultUpstreamURL
	}
	logger := env.Logger
	if logger == nil {
		logger = logging.New("relay-jellyfin", true)
	}
	broker, err := NewBroker(BrokerConfig{
		Secret:      sidecarValue(env, brokerSecretKey, brokerSecretEnv),
		UpstreamURL: upstream,
		Listen:      listen,
		Logger:      logger,
	})
	if err != nil {
		return nil, err
	}
	if err := broker.Start(ctx, listen); err != nil {
		return nil, err
	}
	return broker.Stop, nil
}

func sidecarValue(env capability.SidecarEnv, key, envKey string) string {
	if env.Get != nil {
		if value := strings.TrimSpace(env.Get(key)); value != "" {
			return value
		}
		if value := strings.TrimSpace(env.Get(envKey)); value != "" {
			return value
		}
	}
	return ""
}
