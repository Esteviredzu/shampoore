package status

import (
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
)

type reporter interface {
	MultipipeStatus() Snapshot
}

type lastRecvReporter interface {
	Health() tunnel.HealthSnapshot
}

func Build(mux multiplexing.StreamMultiplexer, singleName string) Snapshot {
	if mux == nil {
		return New(ModeStopped)
	}
	if rep, ok := mux.(reporter); ok {
		snap := rep.MultipipeStatus()
		if snap.Mode == "" {
			snap.Mode = ModeBond
		}
		if snap.Subflows == nil {
			snap.Subflows = []Subflow{}
		}
		for i := range snap.Subflows {
			if snap.Subflows[i].Engine == "" {
				snap.Subflows[i].Engine = EngineForTube(snap.Subflows[i].Name)
			}
		}
		return snap
	}
	return Snapshot{
		Mode:     ModeSingle,
		Subflows: []Subflow{SingleSubflow(mux, singleName)},
	}
}

func SingleSubflow(mux multiplexing.StreamMultiplexer, singleName string) Subflow {
	name := strings.TrimSpace(singleName)
	if name == "" {
		name = "transport"
	}
	entry := Subflow{
		Name:   CleanName(name),
		Engine: EngineForTube(name),
		State:  StateReady,
	}
	if done, ok := mux.(interface{ Done() <-chan struct{} }); ok {
		if ch := done.Done(); ch != nil {
			select {
			case <-ch:
				entry.State = StateDead
				entry.LastError = "transport session ended"
			default:
			}
		}
	}
	if lr, ok := mux.(lastRecvReporter); ok {
		if idle := IdleMsSince(lr.Health().LastRecv, time.Now()); idle > 0 {
			entry.IdleMs = idle
		}
	}
	return entry
}

func EngineForTube(name string) string {
	name = strings.TrimSpace(CleanName(name))
	if i := strings.IndexByte(name, '#'); i > 0 {
		name = name[:i]
	}
	kind := app.DescriptorEngine(name)
	if kind == "" {
		return ""
	}
	return app.EngineName(kind)
}
