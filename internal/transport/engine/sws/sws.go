package sws

import (
	"github.com/Esteviredzu/shampoore/internal/app"
)

const Kind = "sws"

func init() {
	if err := Register(); err != nil {
		panic(err)
	}
}

func Register() error {
	return app.RegisterEngine(app.EngineDescriptor{
		Kind:        Kind,
		DisplayName: "Shampoore WebSocket (sws)",
		Description: "Full-duplex WebSocket channel: framing, padding, batching, backpressure",
	})
}
