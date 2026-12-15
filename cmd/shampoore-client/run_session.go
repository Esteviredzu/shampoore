package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/runtime"
	"github.com/Esteviredzu/shampoore/internal/socks5"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type clientSession struct {
	ctx      context.Context
	cancel   context.CancelFunc
	settings *app.Settings
	mode     app.Mode
	filter   *geofilter.Filter
	logger   logging.ContextLogger
	opts     *runOptions

	rt  *app.Runtime
	mux multiplexing.StreamMultiplexer

	socks *socks5.LocalServer

	mu      sync.Mutex
	stats   *transport.StatsAggregator
	single  string
	updated time.Time

	statusMu    sync.Mutex
	statusLines int
}

func newClientSession(
	ctx context.Context,
	cancel context.CancelFunc,
	settings *app.Settings,
	mode app.Mode,
	filter *geofilter.Filter,
	lg logging.ContextLogger,
	opts *runOptions,
) (*clientSession, error) {
	sess := &clientSession{
		ctx:      ctx,
		cancel:   cancel,
		settings: settings,
		mode:     mode,
		filter:   filter,
		logger:   lg,
		opts:     opts,
		single:   settings.Type,
		stats:    transport.NewStatsAggregator(),
	}
	if err := sess.start(); err != nil {
		sess.shutdown()
		return nil, err
	}
	return sess, nil
}

func (s *clientSession) start() error {
	rt, mux, err := app.BuildClient(s.ctx, s.settings, s.logger, app.WithIdleController(nil))
	if err != nil {
		return fmt.Errorf("build runtime: %w", err)
	}
	if err := mux.Start(s.ctx); err != nil {
		return fmt.Errorf("mux start: %w", err)
	}
	if err := rt.Start(s.ctx); err != nil {
		return fmt.Errorf("runtime start: %w", err)
	}
	s.mu.Lock()
	s.rt, s.mux = rt, mux
	s.mu.Unlock()

	switch s.mode {
	case app.ModeSOCKS5:
		listen := s.settings.EffectiveAdvanced().String("socks5_listen", "127.0.0.1:1080")
		srv := socks5.NewLocalServer(listen, mux, s.logger, app.IPv4Only)
		srv.SetGeoFilter(s.filter, false)
		s.socks = srv
		go func() {
			if err := srv.ListenAndServe(s.ctx); err != nil && s.ctx.Err() == nil {
				log.Printf("socks5 stopped: %v", err)
				s.cancel()
			}
		}()
		fmt.Printf("client: SOCKS5 listening on %s\n", listen)

	case app.ModeTUN:
		go func() {
			if err := runtime.StartClientTUN(s.ctx, s.settings, rt, mux, s.filter); err != nil && s.ctx.Err() == nil {
				log.Printf("tun stopped: %v", err)
				s.cancel()
			}
		}()
		fmt.Printf("client: TUN %s starting\n",
			s.settings.EffectiveAdvanced().String("tun_name", "shampoore0"))
	}
	return nil
}

func (s *clientSession) modeLabel() string {
	switch s.mode {
	case app.ModeTUN:
		return "tun"
	default:
		return "socks5"
	}
}

func (s *clientSession) serve(ctx context.Context) {
	var wg sync.WaitGroup
	if s.opts.statsEvery > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.runStatus(ctx)
		}()
	}
	if s.opts.healthProbe {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runHealthLoop(ctx, s.currentMux(), s.logger, healthOptions{})
		}()
	}

	<-ctx.Done()
	fmt.Println("client: stopping")
	s.shutdown()
	wg.Wait()
	fmt.Println("client: stopped")
}

func (s *clientSession) currentMux() multiplexing.StreamMultiplexer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mux
}

func (s *clientSession) shutdown() {
	s.mu.Lock()
	rt, mux := s.rt, s.mux
	s.rt, s.mux = nil, nil
	s.mu.Unlock()

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if rt != nil {
		if err := rt.Stop(stopCtx); err != nil {
			log.Printf("client: stop runtime: %v", err)
		}
	}
	if mux != nil {
		if err := mux.Stop(stopCtx); err != nil {
			log.Printf("client: stop mux: %v", err)
		}
	}
}

func (s *clientSession) reloadRules(paths []string) error {
	if s.filter == nil {
		return nil
	}
	if err := s.filter.LoadFiles(paths); err != nil {
		return err
	}
	s.mu.Lock()
	rt := s.rt
	s.mu.Unlock()
	if rt != nil {
		rt.NotifyNetworkChanged()
	}
	return nil
}

func (s *clientSession) notifyNetworkChanged() {
	s.mu.Lock()
	rt := s.rt
	s.mu.Unlock()
	if rt != nil {
		rt.NotifyNetworkChanged()
	}
}

func (s *clientSession) statusSnapshot() status.Snapshot {
	return status.Build(s.currentMux(), s.single)
}

func (s *clientSession) statsAggregator() *transport.StatsAggregator {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

func handleSignals(ctx context.Context, sess *clientSession, _ *geofilter.Filter, rules []string, lg logging.ContextLogger) {
	ch := make(chan os.Signal, 4)
	signal.Notify(ch, syscall.SIGHUP, syscall.SIGUSR1)
	go func() {
		defer signal.Stop(ch)
		for {
			select {
			case <-ctx.Done():
				return
			case sig, ok := <-ch:
				if !ok {
					return
				}
				switch sig {
				case syscall.SIGHUP:
					if err := sess.reloadRules(rules); err != nil {
						lg.Warn("client: reload rules: ", err)
						continue
					}
					sess.notifyNetworkChanged()
					lg.Info("client: rules reloaded; transports notified")
				case syscall.SIGUSR1:
					printSessionStatus(os.Stdout, sess, true)
				}
			}
		}
	}()
}

func openLogFile(path string) (io.WriteCloser, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open log file %s: %w", path, err)
	}
	return f, nil
}

func contextBackground() context.Context { return context.Background() }
