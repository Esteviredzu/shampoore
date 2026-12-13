package jellyfin

import "github.com/Esteviredzu/shampoore/internal/transport/mimic"

func RegisterClientBuilders() { mimic.RegisterClientBuilders(spec()) }

func RegisterServerBuilders() { mimic.RegisterServerBuilders(spec()) }
