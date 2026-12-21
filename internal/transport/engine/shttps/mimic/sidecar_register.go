package mimic

import (
	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
)

func RegisterRelaySidecars(specs ...Spec) {
	for _, spec := range specs {
		spec := spec
		app.MustRegisterRelaySidecars(spec.Kind, func() []capability.RelaySidecar {
			return []capability.RelaySidecar{BrokerSidecar(spec)}
		})
	}
}
