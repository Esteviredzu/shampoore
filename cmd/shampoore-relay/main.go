package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/sws/relay"
	"github.com/Esteviredzu/shampoore/internal/version"

	_ "github.com/Esteviredzu/shampoore/internal/transport/all/relay"
)

func main() {
	listen := flag.String("listen", envDefault("SHAMPOORE_RELAY_LISTEN", ":8787"), "HTTP listen address for the WebSocket relay (empty disables it)")
	password := flag.String("password", os.Getenv("SHAMPOORE_RELAY_PASSWORD"), "shared room password")
	decoyDir := flag.String("decoy-dir", os.Getenv("SHAMPOORE_RELAY_DECOY_DIR"), "optional directory with a decoy site (must contain index.html); the shared /ws-shape.json profile and the decoy feed are served regardless")
	maxSize := flag.Int64("max-message-size", envInt64("SHAMPOORE_RELAY_MAX_MESSAGE", relay.DefaultMaxMessageSize), "maximum websocket message size")
	showVersion := flag.Bool("version", false, "print version and exit")

	sidecarFlags := newSidecarFlags()
	sidecarFlags.register()
	flag.Parse()

	if *showVersion {
		fmt.Println("shampoore-relay", version.Full())
		return
	}

	logger := logging.New("relay", true)
	srv := relay.New(*password)
	srv.SetMaxMessageSize(*maxSize)
	if *decoyDir != "" {
		srv.SetDecoyDir(*decoyDir)
		logger.Info("relay: decoy site directory ", *decoyDir)
	}
	logger.Info("relay: traffic shape ", srv.ShapeSource())
	if err := srv.ShapeError(); err != nil {
		logger.Warn("relay: ws-shape.json: ", err, " (using defaults)")
	}
	if *password == "" && *listen != "" {
		logger.Warn("relay: password is empty; anyone can join relay rooms")
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	stops := startSidecars(ctx, sidecarFlags.env(logger), logger)
	defer func() {
		for i := len(stops) - 1; i >= 0; i-- {
			if err := stops[i](context.Background()); err != nil {
				logger.Warn("relay: stop sidecar: ", err)
			}
		}
	}()

	if *listen == "" {
		if len(stops) == 0 {
			logger.Warn("relay: no relay or sidecar services are enabled")
		}
		<-ctx.Done()
	} else {
		logger.Info("relay: listening on ", *listen)
		if err := srv.Run(ctx, *listen); err != nil {
			logger.Error("relay: ", err)
			os.Exit(1)
		}
	}
	logger.Info("relay: stopped")
}

func startSidecars(ctx context.Context, env capability.SidecarEnv, logger logging.ContextLogger) []capability.SidecarStop {
	var stops []capability.SidecarStop
	for _, sidecar := range app.AllRelaySidecars() {
		if sidecar.Start == nil {
			continue
		}
		if sidecar.Enabled != nil && !sidecar.Enabled(env) {
			continue
		}
		stop, err := sidecar.Start(ctx, env)
		if err != nil {
			logger.Error("relay: sidecar ", sidecar.Name, ": ", err)
			os.Exit(1)
		}
		if stop == nil {
			continue
		}
		logger.Info("relay: sidecar ", sidecar.Name, " started")
		stops = append(stops, stop)
	}
	return stops
}

type sidecarFlags struct {
	values map[string]*string
}

func newSidecarFlags() *sidecarFlags {
	return &sidecarFlags{values: map[string]*string{}}
}

func (s *sidecarFlags) register() {
	seen := map[string]struct{}{}
	for _, sidecar := range app.AllRelaySidecars() {
		for _, key := range sidecar.Options {
			if key == "" {
				continue
			}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			s.values[key] = flag.String(key, os.Getenv(sidecarEnvName(key)),
				"sidecar option for "+sidecar.Name+" (managed by the transport)")
		}
	}
}

func (s *sidecarFlags) env(logger logging.ContextLogger) capability.SidecarEnv {
	return capability.SidecarEnv{
		Get: func(key string) string {
			if ptr, ok := s.values[key]; ok && ptr != nil {
				return *ptr
			}
			return os.Getenv(sidecarEnvName(key))
		},
		Logger: logger,
	}
}

func sidecarEnvName(key string) string {
	out := make([]byte, 0, len(key)+len("SHAMPOORE_RELAY_"))
	out = append(out, "SHAMPOORE_RELAY_"...)
	for i := 0; i < len(key); i++ {
		c := key[i]
		switch {
		case c >= 'a' && c <= 'z':
			out = append(out, c-32)
		case c == '-':
			out = append(out, '_')
		default:
			out = append(out, c)
		}
	}
	return string(out)
}

func envDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt64(key string, def int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}
