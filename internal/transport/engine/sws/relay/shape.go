package relay

import (
	"math/rand/v2"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/time/rate"

	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
)

type shapeState struct {
	mu     sync.RWMutex
	config swsengine.Shape
	source string
	err    error
}

func (s *Server) Shape() swsengine.Shape {
	if s == nil {
		return swsengine.Default()
	}
	s.shape.mu.RLock()
	cfg := s.shape.config
	s.shape.mu.RUnlock()
	if cfg.Version == 0 {
		return swsengine.Default()
	}
	return cfg
}

func (s *Server) ShapeSource() string {
	s.shape.mu.RLock()
	defer s.shape.mu.RUnlock()
	return s.shape.source
}

func (s *Server) ShapeError() error {
	s.shape.mu.RLock()
	defer s.shape.mu.RUnlock()
	return s.shape.err
}

func (s *Server) reloadShape() {
	dir := s.DecoyDir()
	cfg, found, err := swsengine.LoadDir(dir)

	s.shape.mu.Lock()
	defer s.shape.mu.Unlock()
	s.shape.err = err
	switch {
	case err != nil:
		s.shape.config = swsengine.Default()
		s.shape.source = "default (invalid " + swsengine.FileName + ")"
	case found:
		s.shape.config = cfg
		s.shape.source = filepath.Join(dir, swsengine.FileName)
	default:
		s.shape.config = swsengine.Default()
		s.shape.source = "embedded " + swsengine.FileName
	}
}

func (s *Server) pingEvery() time.Duration {
	if s.pingInterval > 0 {
		return s.pingInterval
	}
	if d := durationMs(s.Shape().Pulse.PingIntervalMs); d > 0 {
		return d
	}
	return defaultPingInterval
}

func (s *Server) pongWaitDuration() time.Duration {
	if s.pongWait > 0 {
		return s.pongWait
	}
	wait := durationMs(s.Shape().Pulse.ReadIdleMs)
	if wait < tunnelRoomIdleFloor {
		wait = tunnelRoomIdleFloor
	}
	return wait
}

func (s *Server) nextTickDelayFor(silent bool) time.Duration {
	if s.tickDelay != nil {
		return s.tickDelay()
	}
	return tickDelayFor(s.Shape().Decoy, silent)
}

func tickDelayFor(decoy swsengine.Decoy, silent bool) time.Duration {
	if silent {
		if idle := durationMs(decoy.IdleIntervalMs); idle > 0 {
			return idle
		}
	}
	base := durationMs(decoy.TickIntervalMs)
	if base <= 0 {
		base = minTickDelay
	}
	jitter := durationMs(decoy.TickJitterMs)
	if jitter <= 0 {
		return base
	}
	return base + time.Duration(rand.Int64N(int64(jitter)+1))
}

func decoyLimiter(r swsengine.Rate) *rate.Limiter {
	if r.MaxRateKBps <= 0 {
		return nil
	}
	burst := r.BurstBytes
	if burst <= 0 {
		burst = swsengine.Default().Rate.BurstBytes
	}
	return rate.NewLimiter(rate.Limit(r.MaxRateKBps*1024), burst)
}

func durationMs(ms int) time.Duration {
	return time.Duration(ms) * time.Millisecond
}
