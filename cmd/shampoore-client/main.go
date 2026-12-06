package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/netdial"
	"github.com/Esteviredzu/shampoore/internal/runtime"
	"github.com/Esteviredzu/shampoore/internal/socks5"

	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
)

func main() {
	configPath := flag.String("c", "config.json", "config file or shampoore:// URL")
	modeFlag := flag.String("m", "socks5",
		"mode: socks5 (local SOCKS5 proxy only) | tun (full VPN)")
	rulesDir := flag.String("rules-dir", "./rules",
		"directory with geoip rule files (.txt or .json); matching IPs bypass VPN")
	configIndex := flag.Int("index", 0, "config index when -c points at a /sub payload")
	flag.Parse()

	mode := app.Mode(*modeFlag)
	switch mode {
	case app.ModeSOCKS5, app.ModeTUN:
	default:
		log.Fatalf("mode: invalid %q (want socks5|tun)", *modeFlag)
	}

	s, err := app.ParseSource(*configPath)
	if err != nil {
		subscription, subErr := loadSubscription(*configPath)
		if subErr != nil {
			log.Fatalf("config: %v", err)
		}
		if *configIndex < 0 || *configIndex >= len(subscription) {
			log.Fatalf("config: index %d is out of range (%d configs)", *configIndex, len(subscription))
		}
		s = subscription[*configIndex]
	}

	debug := app.LogLevel == "debug" || app.LogLevel == "trace"
	lg := logging.New("client", debug)

	filter := geofilter.NewFilter(geofilter.ActionBypass)
	if err := filter.LoadDir(*rulesDir); err != nil {
		lg.Warn("client: rules load: ", err)
	}

	hasEnabled := false
	for _, r := range filter.Rules() {
		if r.Enabled {
			hasEnabled = true
			break
		}
	}
	if !hasEnabled {
		filter.EnableAll()
	}

	for _, r := range filter.Rules() {
		lg.Info("client: rule loaded: ", r.Name, " cidrs=", len(r.CIDRs), " enabled=", r.Enabled)
	}

	ctx, cancel := signal.NotifyContext(
		context.Background(), os.Interrupt, syscall.SIGTERM,
	)
	defer cancel()

	if mode == app.ModeTUN {

		if netdial.EnableTUNMarker() {
			defer netdial.SetMarker(0)
		} else {
			log.Printf("client: SO_MARK is not permitted; using legacy /32 bypass routes")
		}
	}

	rt, mux, err := app.BuildClient(ctx, s, lg)
	if err != nil {
		log.Fatalf("build runtime: %v", err)
	}

	if err := mux.Start(ctx); err != nil {
		log.Fatalf("mux start: %v", err)
	}
	if err := rt.Start(ctx); err != nil {
		log.Fatalf("runtime start: %v", err)
	}

	eff := s.EffectiveAdvanced()

	switch mode {
	case app.ModeSOCKS5:
		listen := socks5.NormalizeListen(eff.String("socks5_listen", "127.0.0.1:1080"))
		srv := socks5.NewLocalServer(listen, mux, lg, app.IPv4Only)
		srv.SetGeoFilter(filter, false)
		go func() {
			if err := srv.ListenAndServe(ctx); err != nil {
				log.Printf("socks5 stopped: %v", err)
			}
		}()

	case app.ModeTUN:
		go func() {
			if err := runtime.StartClientTUN(ctx, s, rt, mux, filter); err != nil {
				log.Printf("tun stopped: %v", err)
				cancel()
			}
		}()
		println("tun enabled on", eff.String("tun_name", "shampoore0"))
	}

	println("client: ready")
	<-ctx.Done()
	println("client: stopping")

	stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelStop()

	_ = rt.Stop(stopCtx)
	_ = mux.Stop(stopCtx)

	println("client: stopped")
}

func loadSubscription(source string) ([]*app.Settings, error) {
	source = strings.TrimSpace(source)
	if source == "" {
		return nil, fmt.Errorf("config: empty source")
	}
	if strings.HasPrefix(source, app.URLScheme+"://") ||
		strings.HasPrefix(source, "[") || strings.HasPrefix(source, "{") {
		return app.ParseSubscriptionSource(source)
	}
	data, err := os.ReadFile(source)
	if err != nil {
		return nil, err
	}
	return app.ParseSubscription(data)
}
