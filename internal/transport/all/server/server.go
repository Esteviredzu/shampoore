package server

import (
	_ "github.com/Esteviredzu/shampoore/internal/multipipe"
	"github.com/Esteviredzu/shampoore/internal/transport/jellyfin"
	"github.com/Esteviredzu/shampoore/internal/transport/livekit_datachannel"
	"github.com/Esteviredzu/shampoore/internal/transport/raw_ws"
	"github.com/Esteviredzu/shampoore/internal/transport/silo"
	"github.com/Esteviredzu/shampoore/internal/transport/yandex"
	"github.com/Esteviredzu/shampoore/internal/transport/yandex_telemost_raw"
	"github.com/Esteviredzu/shampoore/internal/transport/yandex_telemost_squares"
)

func init() {
	jellyfin.RegisterServerBuilders()
	livekit_datachannel.RegisterServerBuilders()
	raw_ws.RegisterServerBuilders()
	silo.RegisterServerBuilders()
	yandex.RegisterServerBuilders()
	yandex_telemost_raw.RegisterServerBuilders()
	yandex_telemost_squares.RegisterServerBuilders()
}
