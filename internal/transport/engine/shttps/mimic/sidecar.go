package mimic

import (
	"context"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/logging"
)

func BrokerSidecar(spec Spec) capability.RelaySidecar {
	prefix := spec.SidecarPrefix()
	listenKey := prefix + "-listen"
	secretKey := prefix + "-secret"
	upstreamKey := prefix + "-upstream"
	listenEnv := sidecarEnvName(listenKey)
	secretEnv := sidecarEnvName(secretKey)
	upstreamEnv := sidecarEnvName(upstreamKey)

	return capability.RelaySidecar{
		Name:    prefix + "-broker",
		Options: []string{listenKey, secretKey, upstreamKey},
		Enabled: func(env capability.SidecarEnv) bool {
			return sidecarValue(env, listenKey, listenEnv) != ""
		},
		Start: func(ctx context.Context, env capability.SidecarEnv) (capability.SidecarStop, error) {
			listen := sidecarValue(env, listenKey, listenEnv)
			if listen == "" {
				return nil, nil
			}
			upstream := sidecarValue(env, upstreamKey, upstreamEnv)
			if upstream == "" {
				upstream = spec.DefaultUpstreamURL
			}
			logger := env.Logger
			if logger == nil {
				logger = logging.New("relay-"+prefix, true)
			}
			broker, err := NewBroker(spec, spec.ProfileFor(""), BrokerConfig{
				Secret:      sidecarValue(env, secretKey, secretEnv),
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
		},
	}
}

func sidecarEnvName(key string) string {
	upper := strings.ToUpper(strings.ReplaceAll(key, "-", "_"))
	return "SHAMPOORE_RELAY_" + upper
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
