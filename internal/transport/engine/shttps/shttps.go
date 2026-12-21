package shttps

import (
	"github.com/Esteviredzu/shampoore/internal/app"
)

const Kind = "shttps"

func init() {
	if err := Register(); err != nil {
		panic(err)
	}
}

func Register() error {
	return app.RegisterEngine(app.EngineDescriptor{
		Kind:        Kind,
		DisplayName: "Shampoore HTTPS (shttps)",
		Description: "Long-lived HTTP request pair (downlink stream + uplink POST): framing, padding, batching, backpressure",
	})
}
