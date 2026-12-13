package jellyfin

import "github.com/Esteviredzu/shampoore/internal/transport/mimic"

func RegisterRelaySidecars() { mimic.RegisterRelaySidecars(spec()) }
