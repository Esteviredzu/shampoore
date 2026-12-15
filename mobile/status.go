package mobile

import (
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

var multipipeStatusJSON = transport.NewJSONCache(300 * time.Millisecond)

var singleTransportName atomicString

type atomicString struct {
	mu sync.Mutex
	v  string
}

func (a *atomicString) Store(s string) {
	a.mu.Lock()
	a.v = s
	a.mu.Unlock()
}

func (a *atomicString) Load() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.v
}

func GetMultipipeStatus() string {
	mux := currentMuxSnapshot()
	payload, err := multipipeStatusJSON.Get(func() ([]byte, error) {
		return json.Marshal(status.Build(mux, singleTransportName.Load()))
	})
	if err != nil {
		return `{"mode":"stopped","subflows":[]}`
	}
	return string(payload)
}

func currentMuxSnapshot() multiplexing.StreamMultiplexer {
	statsMu.Lock()
	defer statsMu.Unlock()
	return currentMux
}

func engineForTube(name string) string {
	return status.EngineForTube(name)
}

func rememberSingleTransport(kind string) {
	kind = strings.TrimSpace(kind)
	if kind == "" || kind == "multi" {
		return
	}
	singleTransportName.Store(kind)
}
