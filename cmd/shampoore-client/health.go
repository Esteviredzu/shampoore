package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
)

const (
	exitProbeMetadataKey = "probe"
	exitProbeMetadataVal = "exit"
	netProbeMetadataVal  = "net"

	exitProbeReply = "ok\n"

	probeTimeout = 5 * time.Second

	defaultHealthInterval = 30 * time.Second

	healthFailureLimit = 3
)

type healthReport struct {
	ExitReachable       bool   `json:"exit_reachable"`
	InternetVerified    bool   `json:"internet_verified"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	LastError           string `json:"last_error,omitempty"`
	LastProbe           string `json:"last_probe,omitempty"`
	Mode                string `json:"mode,omitempty"`
}

type healthOptions struct {
	Interval   time.Duration
	Net        bool
	AsJSON     bool
	ErrorsOnly bool
}

func runHealthLoop(ctx context.Context, mux multiplexing.StreamMultiplexer, lg logging.ContextLogger, opts healthOptions) {
	if mux == nil {
		return
	}
	interval := opts.Interval
	if interval <= 0 {
		interval = defaultHealthInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	failures := 0
	probe := func() healthReport {
		probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
		err := probeExit(probeCtx, mux)
		report := healthReport{LastProbe: time.Now().Format(time.RFC3339)}
		if err == nil {
			report.ExitReachable = true
			if opts.Net {
				supported, netErr := probeInternet(probeCtx, mux)
				if supported && netErr == nil {
					report.InternetVerified = true
				}
				if supported && netErr != nil {
					err = netErr
				}
			}
		}
		cancel()
		if err != nil {
			report.LastError = err.Error()
		}
		return report
	}

	emit := func(report healthReport, first bool) {
		if ctx.Err() != nil {
			return
		}
		if report.LastError != "" {
			failures++
			report.ConsecutiveFailures = failures
			lg.Warn("health: probe failed (", failures, "): ", report.LastError)
			if failures == healthFailureLimit {
				lg.Warn("health: exit node looks unreachable; the tunnel stays up and keeps retrying")
			}
		} else {
			if failures >= healthFailureLimit {
				lg.Info("health: exit node reachable again")
			}
			failures = 0
		}
		if opts.AsJSON {
			data, err := json.MarshalIndent(report, "", "  ")
			if err == nil {
				fmt.Println(string(data))
			}
			return
		}
		if first || report.LastError != "" || failures == 0 {
			fmt.Printf("%s exit=%v internet=%v failures=%d%s\n",
				report.LastProbe, report.ExitReachable, report.InternetVerified,
				report.ConsecutiveFailures, suffixError(report.LastError))
		}
	}

	emit(probe(), true)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			emit(probe(), false)
		}
	}
}

func suffixError(err string) string {
	if strings.TrimSpace(err) == "" {
		return ""
	}
	return " error=" + err
}

func cmdHealth(args []string) int {
	var (
		asJSON   bool
		watch    bool
		interval time.Duration
		netProbe bool
	)
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.BoolVar(&asJSON, "json", false, "print JSON")
		fs.BoolVar(&watch, "watch", false, "keep probing")
		fs.DurationVar(&interval, "interval", defaultHealthInterval, "probe interval for --watch")
		fs.BoolVar(&netProbe, "net", false, "also verify internet access through the exit")
	})
	if err != nil {
		return 2
	}
	_ = positional

	settings, label, err := loadRunSettings(&runOptions{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "health: %v\n", err)
		return 1
	}
	ctx, stop := signalContext()
	defer stop()

	sess, err := newClientSession(ctx, stop, settings, appModeSOCKS5(), nil, quietLogger(), &runOptions{statsEvery: 0})
	if err != nil {
		fmt.Fprintf(os.Stderr, "health: %v\n", err)
		return 1
	}
	defer sess.shutdown()

	mux := sess.currentMux()
	if mux == nil {
		fmt.Fprintln(os.Stderr, "health: session did not start")
		return 1
	}
	report := probeOnce(ctx, mux, netProbe)
	report.Mode = sess.modeLabel()
	if asJSON {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "health: %v\n", err)
			return 1
		}
		fmt.Println(string(data))
	} else {
		fmt.Printf("route %s: exit=%v internet=%v%s\n",
			label, report.ExitReachable, report.InternetVerified, suffixError(report.LastError))
	}
	if !report.ExitReachable {
		return 1
	}
	if !watch {
		return 0
	}
	runHealthLoop(ctx, mux, quietLogger(), healthOptions{Interval: interval, Net: netProbe, AsJSON: asJSON})
	return 0
}

func probeOnce(ctx context.Context, mux multiplexing.StreamMultiplexer, netProbe bool) healthReport {
	report := healthReport{LastProbe: time.Now().Format(time.RFC3339)}
	probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	if err := probeExit(probeCtx, mux); err != nil {
		report.LastError = err.Error()
		return report
	}
	report.ExitReachable = true
	if !netProbe {
		return report
	}
	supported, err := probeInternet(probeCtx, mux)
	if !supported {
		return report
	}
	if err != nil {
		report.LastError = err.Error()
		return report
	}
	report.InternetVerified = true
	return report
}

func probeExit(ctx context.Context, mux multiplexing.StreamMultiplexer) error {
	if mux == nil {
		return errors.New("tunnel is not running")
	}
	stream, err := mux.OpenStream(ctx, map[string]any{
		exitProbeMetadataKey: exitProbeMetadataVal,
	})
	if err != nil {
		return fmt.Errorf("open probe stream: %w", err)
	}
	defer stream.Close()

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = stream.Close()
		case <-done:
		}
	}()
	defer close(done)

	buf := make([]byte, len(exitProbeReply))
	if _, err := io.ReadFull(stream, buf); err != nil {
		return fmt.Errorf("read probe reply: %w", err)
	}
	if string(buf) != exitProbeReply {
		return fmt.Errorf("unexpected probe reply %q", string(buf))
	}
	return nil
}

const netProbeErrPrefix = "err:"

func probeInternet(ctx context.Context, mux multiplexing.StreamMultiplexer) (bool, error) {
	if mux == nil {
		return false, errors.New("tunnel is not running")
	}
	stream, err := mux.OpenStream(ctx, map[string]any{
		exitProbeMetadataKey: netProbeMetadataVal,
	})
	if err != nil {
		if strings.Contains(err.Error(), "unknown") {
			return false, nil
		}
		return true, fmt.Errorf("open net probe: %w", err)
	}
	defer stream.Close()

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = stream.Close()
		case <-done:
		}
	}()
	defer close(done)

	reader := bufio.NewReader(io.LimitReader(stream, 256))
	line, err := reader.ReadString('\n')
	if err != nil && line == "" {
		return true, fmt.Errorf("read net probe: %w", err)
	}
	line = strings.TrimRight(line, "\r\n")
	if strings.HasPrefix(line, netProbeErrPrefix) {
		return true, fmt.Errorf("exit has no internet: %s",
			strings.TrimSpace(strings.TrimPrefix(line, netProbeErrPrefix)))
	}
	if line != "ok" {
		return true, fmt.Errorf("unexpected net probe reply %q", line)
	}
	return true, nil
}

func quietLogger() logging.ContextLogger {
	return logging.New("client", false)
}
