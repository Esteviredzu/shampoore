package bond

import (
	"github.com/Esteviredzu/shampoore/internal/transport/silo"
	"github.com/Esteviredzu/shampoore/internal/transport/sws"
)

func init() {
	sws.RegisterClientBuilders()
	sws.RegisterServerBuilders()
	silo.RegisterClientBuilders()
	silo.RegisterServerBuilders()
}
