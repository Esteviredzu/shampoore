package mobile

import (
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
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

type statusReporter interface {
	MultipipeStatus() status.Snapshot
}

type lastRecvReporter interface {
	Health() tunnel.HealthSnapshot
}

func GetMultipipeStatus() string {
	mux := currentMuxSnapshot()
	payload, err := multipipeStatusJSON.Get(func() ([]byte, error) {
		return json.Marshal(buildMultipipeStatus(mux))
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

func buildMultipipeStatus(mux multiplexing.StreamMultiplexer) status.Snapshot {
	if mux == nil {
		return status.New(status.ModeStopped)
	}
	if rep, ok := mux.(statusReporter); ok {
		snap := rep.MultipipeStatus()
		if snap.Mode == "" {
			snap.Mode = status.ModeBond
		}
		if snap.Subflows == nil {
			snap.Subflows = []status.Subflow{}
		}
		for i := range snap.Subflows {
			if snap.Subflows[i].Engine == "" {
				snap.Subflows[i].Engine = engineForTube(snap.Subflows[i].Name)
			}
		}
		return snap
	}

	return status.Snapshot{
		Mode:     status.ModeSingle,
		Subflows: []status.Subflow{singleSubflow(mux)},
	}
}

func engineForTube(name string) string {
	name = strings.TrimSpace(status.CleanName(name))
	if i := strings.IndexByte(name, '#'); i > 0 {
		name = name[:i]
	}
	kind := app.DescriptorEngine(name)
	if kind == "" {
		return ""
	}
	return app.EngineName(kind)
}

func singleSubflow(mux multiplexing.StreamMultiplexer) status.Subflow {
	name := singleTransportName.Load()
	if name == "" {
		name = "transport"
	}
	entry := status.Subflow{
		Name:   status.CleanName(name),
		Engine: engineForTube(name),
		State:  status.StateReady,
	}
	if done, ok := mux.(interface{ Done() <-chan struct{} }); ok {
		if ch := done.Done(); ch != nil {
			select {
			case <-ch:
				entry.State = status.StateDead
				entry.LastError = "transport session ended"
			default:
			}
		}
	}
	if lr, ok := mux.(lastRecvReporter); ok {
		if idle := status.IdleMsSince(lr.Health().LastRecv, time.Now()); idle > 0 {
			entry.IdleMs = idle
		}
	}
	return entry
}

func rememberSingleTransport(kind string) {
	kind = strings.TrimSpace(kind)
	if kind == "" || kind == "multi" {
		return
	}
	singleTransportName.Store(kind)
}
