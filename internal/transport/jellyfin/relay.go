package jellyfin

import (
	_ "embed"
)

//go:embed relay_compose.yml.tmpl
var relayComposeTemplate string
