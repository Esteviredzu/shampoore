package relay

import (
	_ "github.com/Esteviredzu/shampoore/internal/transport/all/metadata"
	"github.com/Esteviredzu/shampoore/internal/transport/jellyfin"
)

func init() {
	jellyfin.RegisterRelaySidecars()
}
