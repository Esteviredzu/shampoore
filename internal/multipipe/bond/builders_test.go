package bond

import (
	"github.com/Esteviredzu/shampoore/internal/transport/raw_ws"
	"github.com/Esteviredzu/shampoore/internal/transport/silo"
)

func init() {
	raw_ws.RegisterClientBuilders()
	raw_ws.RegisterServerBuilders()
	silo.RegisterClientBuilders()
	silo.RegisterServerBuilders()
}
