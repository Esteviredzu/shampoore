package client

import (
	_ "github.com/Esteviredzu/shampoore/internal/multipipe"
	"github.com/Esteviredzu/shampoore/internal/transport/jellyfin"
	"github.com/Esteviredzu/shampoore/internal/transport/livekit_datachannel"
	"github.com/Esteviredzu/shampoore/internal/transport/silo"
	"github.com/Esteviredzu/shampoore/internal/transport/sws"
	"github.com/Esteviredzu/shampoore/internal/transport/vks3"
	"github.com/Esteviredzu/shampoore/internal/transport/yandex"
	"github.com/Esteviredzu/shampoore/internal/transport/yandex_telemost_raw"
	"github.com/Esteviredzu/shampoore/internal/transport/yandex_telemost_squares"
)

func init() {
	jellyfin.RegisterClientBuilders()
	livekit_datachannel.RegisterClientBuilders()
	sws.RegisterClientBuilders()
	silo.RegisterClientBuilders()
	vks3.RegisterClientBuilders()
	yandex.RegisterClientBuilders()
	yandex_telemost_raw.RegisterClientBuilders()
	yandex_telemost_squares.RegisterClientBuilders()
}
