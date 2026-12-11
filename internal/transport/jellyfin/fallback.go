package jellyfin

import (
	"net/http"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport/mimic"
)

const stubPage = `<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8"><title>Jellyfin</title></head>
<body><div id="reactRoot">Jellyfin Server</div></body>
</html>
`

func newFallbackHandler(upstream string, logger logging.ContextLogger) http.Handler {
	return mimic.ProxyHandler(upstream, logger, stubHandler())
}

func stubHandler() http.Handler {
	return mimic.StubHandler(map[string]mimic.StubResponse{
		"/System/Info/Public": mimic.JSONStub(`{"ServerName":"Media Server","Version":"10.9.11","ProductName":"Jellyfin Server","OperatingSystem":"Linux","Id":"6d4b1f1e9f3a4f0d8b6c2a5e7f1d3c9b"}`),
		"/System/Endpoint":    mimic.JSONStub(`{"IsLocal":false,"IsInNetwork":true}`),
		"/SyncPlay/List":      mimic.JSONStub(`[]`),
		"/":                   mimic.HTMLStub(stubPage),
		"/web":                mimic.HTMLStub(stubPage),
		"/web/index.html":     mimic.HTMLStub(stubPage),
	})
}
