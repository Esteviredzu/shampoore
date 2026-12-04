package relay

import (
	"crypto/sha256"
	"encoding/hex"
	"math/rand/v2"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/Esteviredzu/shampoore/internal/wsshape"
)

type shapeState struct {
	mu     sync.RWMutex
	config wsshape.Config
	source string
	err    error
}

func (s *Server) Shape() wsshape.Config {
	if s == nil {
		return wsshape.Default()
	}
	s.shape.mu.RLock()
	cfg := s.shape.config
	s.shape.mu.RUnlock()
	if cfg.Version == 0 {
		return wsshape.Default()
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
	cfg, found, err := wsshape.LoadDir(dir)

	s.shape.mu.Lock()
	defer s.shape.mu.Unlock()
	s.shape.err = err
	switch {
	case err != nil:
		s.shape.config = wsshape.Default()
		s.shape.source = "default (invalid " + wsshape.FileName + ")"
	case found:
		s.shape.config = cfg
		s.shape.source = filepath.Join(dir, wsshape.FileName)
	default:
		s.shape.config = wsshape.Default()
		s.shape.source = "embedded " + wsshape.FileName
	}
}

func (s *Server) serveShape(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		s.serveDecoy(w, r)
		return
	}
	body, err := wsshape.Marshal(s.Shape())
	if err != nil {
		s.serveDecoy(w, r)
		return
	}
	etag := formatShapeETag(body)
	header := w.Header()
	header.Set("Content-Type", "application/json; charset=utf-8")
	header.Set("Cache-Control", "public, max-age=300")
	header.Set("ETag", etag)
	if matchShapeETag(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	header.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(body)
}

func formatShapeETag(body []byte) string {
	sum := sha256.Sum256(body)
	return `"` + hex.EncodeToString(sum[:12]) + `"`
}

func matchShapeETag(raw, etag string) bool {
	for _, candidate := range strings.Split(raw, ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" || candidate == etag {
			return true
		}
	}
	return false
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
	if d := durationMs(s.Shape().Pulse.ReadIdleMs); d > 0 {
		return d
	}
	return defaultPongWait
}

func (s *Server) nextTickDelay() time.Duration {
	return s.nextTickDelayFor(false)
}

func (s *Server) nextTickDelayFor(silent bool) time.Duration {
	if s.tickDelay != nil {
		return s.tickDelay()
	}
	return tickDelayFor(s.Shape().Decoy, silent)
}

func tickDelayFor(decoy wsshape.Decoy, silent bool) time.Duration {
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

func decoyLimiter(r wsshape.Rate) *rate.Limiter {
	if r.MaxRateKBps <= 0 {
		return nil
	}
	burst := r.BurstBytes
	if burst <= 0 {
		burst = wsshape.Default().Rate.BurstBytes
	}
	return rate.NewLimiter(rate.Limit(r.MaxRateKBps*1024), burst)
}

func durationMs(ms int) time.Duration {
	return time.Duration(ms) * time.Millisecond
}
