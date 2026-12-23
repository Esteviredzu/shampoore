package sobj

import "github.com/Esteviredzu/shampoore/internal/app"

const Kind = "sobj"

func init() {
	if err := Register(); err != nil {
		panic(err)
	}
}

func Register() error {
	return app.RegisterEngine(app.EngineDescriptor{
		Kind:        Kind,
		DisplayName: "Secure object storage",
		Description: "S3-compatible object store polled as a byte channel",
	})
}
