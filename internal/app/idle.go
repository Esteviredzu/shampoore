package app

import (
	"context"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const idleSampleEvery = time.Second

var idleStreamActivityWindow = 30 * time.Second

type idleLayerSource func() []transport.Layer

type idleStreamCounter interface {
	ActiveStreams() int
}

type idleQueueCounter interface {
	QueuedBytes() int64
}

func (r *Runtime) SetIdleTelemetry(src func() []transport.Layer, mux any) {
	if r == nil {
		return
	}
	r.idleMu.Lock()
	r.idleLayers = idleLayerSource(src)
	r.idleMux = mux
	r.idleMu.Unlock()
}

func (r *Runtime) SetIdleSampling(ctx context.Context) {
	if r == nil {
		return
	}
	r.idleMu.Lock()
	src := r.idleLayers
	mux := r.idleMux
	ctl := r.Idle
	if ctl == nil || src == nil {
		r.idleMu.Unlock()
		return
	}
	if r.idleStop != nil {
		r.idleMu.Unlock()
		return
	}
	sampleCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	r.idleStop = cancel
	r.idleDone = done
	r.idleMu.Unlock()

	agg := transport.NewStatsAggregatorWithTTL(idleSampleEvery)
	var prevSent, prevRecv int64
	var lastTraffic time.Time
	sample := func() idle.Sample {
		stats := agg.Update(src())
		sent := stats.Overall.UsefulSent
		recv := stats.Overall.UsefulRecv
		ds := sent - prevSent
		dr := recv - prevRecv
		prevSent, prevRecv = sent, recv
		if ds < 0 {
			ds = 0
		}
		if dr < 0 {
			dr = 0
		}
		if ds > 0 || dr > 0 {
			lastTraffic = time.Now()
		}

		var streams int
		var queued int64
		if sc, ok := mux.(idleStreamCounter); ok {
			streams = sc.ActiveStreams()
		}
		if qc, ok := mux.(idleQueueCounter); ok {
			queued = qc.QueuedBytes()
		}

		if queued == 0 && (lastTraffic.IsZero() || time.Since(lastTraffic) > idleStreamActivityWindow) {
			streams = 0
		}

		downloading := streams > 0 || queued > 0 || dr >= 64<<10
		return idle.Sample{
			Sent:          ds,
			Recv:          dr,
			ActiveStreams: streams,
			QueuedBytes:   queued,
			Downloading:   downloading,
		}
	}

	go func() {
		defer close(done)
		ticker := time.NewTicker(idleSampleEvery)
		defer ticker.Stop()
		for {
			select {
			case <-sampleCtx.Done():
				return
			case <-ticker.C:
				ctl.Apply(sample())

				ctl.Tick()
			}
		}
	}()
}

func (r *Runtime) StopIdleSampling() {
	if r == nil {
		return
	}
	r.idleMu.Lock()
	cancel := r.idleStop
	done := r.idleDone
	r.idleStop = nil
	r.idleDone = nil
	r.idleMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	}
}

func (r *Runtime) IdleState() string {
	if r == nil || r.Idle == nil {
		return idle.Active.String()
	}
	return r.Idle.State().String()
}

type IdleStats struct {
	State     string `json:"idle_state"`
	IdleFor   string `json:"idle_for"`
	IdleForMs int64  `json:"idle_for_ms"`
	ScreenOff bool   `json:"screen_off"`
}

func (r *Runtime) IdleStats() IdleStats {
	if r == nil || r.Idle == nil {
		return IdleStats{State: idle.Active.String()}
	}
	snap := r.Idle.Snapshot()
	return IdleStats{
		State:     snap.State.String(),
		IdleFor:   snap.QuietFor.Round(time.Second).String(),
		IdleForMs: snap.QuietFor.Milliseconds(),
		ScreenOff: snap.ScreenOff,
	}
}
