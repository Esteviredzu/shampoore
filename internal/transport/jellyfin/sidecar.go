package jellyfin

import "github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/mimic"

func RegisterRelaySidecars() { mimic.RegisterRelaySidecars(spec()) }
