package mimic

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/httpstream"
)

type BrokerConfig struct {
	Secret      string
	UpstreamURL string
	Listen      string
	UTLSProfile string
	Logger      logging.ContextLogger
}

type Broker struct {
	spec   Spec
	cfg    BrokerConfig
	logger logging.ContextLogger
	engine *httpstream.PairBroker

	mu       sync.Mutex
	httpSrv  *http.Server
	listener net.Listener
	ctx      context.Context
	cancel   context.CancelFunc
	started  bool
	wg       sync.WaitGroup
}

func NewBroker(spec Spec, profile httpstream.MimicProfile, cfg BrokerConfig) (*Broker, error) {
	cfg.Secret = strings.TrimSpace(cfg.Secret)
	cfg.UpstreamURL = strings.TrimSpace(cfg.UpstreamURL)
	cfg.Listen = strings.TrimSpace(cfg.Listen)
	cfg.UTLSProfile = strings.TrimSpace(cfg.UTLSProfile)
	if cfg.Secret == "" {
		return nil, fmt.Errorf("%s: broker secret is required", spec.Kind)
	}
	if cfg.UpstreamURL == "" {
		cfg.UpstreamURL = spec.DefaultUpstreamURL
	}
	if cfg.Listen == "" {
		cfg.Listen = spec.DefaultBrokerListen
	}
	if cfg.Logger == nil {
		cfg.Logger = logging.New(spec.Kind+"-broker", false)
	}
	engine, err := httpstream.NewPairBroker(profile, httpstream.ServerConfig{
		Secret:          cfg.Secret,
		FallbackHandler: spec.Fallback(cfg.UpstreamURL, cfg.Logger),
		Logger:          cfg.Logger,
	})
	if err != nil {
		return nil, fmt.Errorf("%s: broker: %w", spec.Kind, err)
	}
	return &Broker{spec: spec, cfg: cfg, logger: cfg.Logger, engine: engine}, nil
}

func (b *Broker) Handler() http.Handler {
	if b == nil || b.engine == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "broker is not configured", http.StatusInternalServerError)
		})
	}
	return b.engine
}

func (b *Broker) Addr() string {
	if b == nil {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.listener == nil {
		return ""
	}
	return b.listener.Addr().String()
}

func (b *Broker) Start(ctx context.Context, listen string) error {
	if b == nil || b.engine == nil {
		return errors.New("broker is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	listen = strings.TrimSpace(listen)
	if listen == "" {
		listen = b.cfg.Listen
	}

	b.mu.Lock()
	if b.started {
		b.mu.Unlock()
		return nil
	}
	b.ctx, b.cancel = context.WithCancel(ctx)
	b.started = true
	b.mu.Unlock()

	listener, err := net.Listen("tcp", listen)
	if err != nil {
		b.mu.Lock()
		b.started = false
		if b.cancel != nil {
			b.cancel()
			b.cancel = nil
		}
		b.mu.Unlock()
		return fmt.Errorf("%s: broker listen %s: %w", b.spec.Kind, listen, err)
	}
	httpSrv := &http.Server{
		Handler:           b.engine,
		ReadHeaderTimeout: 10 * time.Second,
	}
	b.mu.Lock()
	if !b.started {
		b.mu.Unlock()
		_ = listener.Close()
		return nil
	}
	b.listener = listener
	b.httpSrv = httpSrv
	b.wg.Add(1)
	b.mu.Unlock()

	go func() {
		defer b.wg.Done()
		if serveErr := httpSrv.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			b.logger.Warn(b.spec.Kind+": broker http server stopped: ", serveErr)
		}
	}()
	b.logger.Info(b.spec.Kind+": rendezvous broker on ", listener.Addr().String(),
		" (upstream=", b.cfg.UpstreamURL, ")")
	return nil
}

func (b *Broker) Stop(ctx context.Context) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	httpSrv := b.httpSrv
	cancel := b.cancel
	b.httpSrv = nil
	b.listener = nil
	b.cancel = nil
	b.started = false
	b.mu.Unlock()

	if httpSrv != nil {
		if ctx == nil {
			var stopCancel context.CancelFunc
			ctx, stopCancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer stopCancel()
		}
		if err := httpSrv.Shutdown(ctx); err != nil {
			b.logger.Debug(b.spec.Kind+": broker http shutdown: ", err)
		}
	}
	if cancel != nil {
		cancel()
	}
	if b.engine != nil {
		if err := b.engine.Close(); err != nil {
			b.logger.Debug(b.spec.Kind+": broker engine close: ", err)
		}
	}
	b.wg.Wait()
	return nil
}

func (b *Broker) SessionCount() int {
	if b == nil || b.engine == nil {
		return 0
	}
	return b.engine.SessionCount()
}

func (b *Broker) RoomCount() int {
	if b == nil || b.engine == nil {
		return 0
	}
	return b.engine.RoomCount()
}

func (b *Broker) WalkLayers() []transport.Layer {
	if b == nil || b.engine == nil {
		return nil
	}
	return RenameLayers(b.engine.WalkLayers(), b.spec.Kind, b.spec.Engine)
}

var _ transport.Telemetry = (*Broker)(nil)
