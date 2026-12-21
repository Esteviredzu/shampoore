package jellyfin

import "github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/mimic"

func RegisterClientBuilders() { mimic.RegisterClientBuilders(spec()) }

func RegisterServerBuilders() { mimic.RegisterServerBuilders(spec()) }
