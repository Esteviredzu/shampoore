package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

func defaultStatusInterval() time.Duration {
	if isTerminal(os.Stdout) {
		return 5 * time.Second
	}
	return 0
}

type statusReport struct {
	Mode     string             `json:"mode"`
	Subflows []status.Subflow   `json:"subflows"`
	Rates    transport.Rates    `json:"rates"`
	Overall  transport.Snapshot `json:"overall"`
	Idle     *idleView          `json:"idle,omitempty"`
	At       string             `json:"at"`
}

type idleView struct {
	State   string `json:"idle_state"`
	IdleFor string `json:"idle_for"`
}

func cmdStatus(args []string) int {
	var (
		asJSON   bool
		watch    bool
		interval time.Duration
	)
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.BoolVar(&asJSON, "json", false, "print JSON")
		fs.BoolVar(&watch, "watch", false, "keep refreshing")
		fs.DurationVar(&interval, "interval", 0, "refresh interval for --watch")
	})
	if err != nil {
		return 2
	}
	_ = positional
	if interval <= 0 {
		interval = defaultStatusInterval()
		if interval <= 0 {
			interval = 5 * time.Second
		}
	}

	print := func() error {
		return printConfigStatus(os.Stdout, asJSON)
	}
	if err := print(); err != nil {
		fmt.Fprintf(os.Stderr, "status: %v\n", err)
		return 1
	}
	if !watch {
		return 0
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	ctx, stop := signalContext()
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return 0
		case <-ticker.C:
			if err := print(); err != nil {
				return 1
			}
		}
	}
}

func printConfigStatus(w io.Writer, asJSON bool) error {
	st, err := openStore()
	if err != nil {
		return err
	}
	records := st.list()

	type routeRow struct {
		Ref    string `json:"ref"`
		Name   string `json:"name,omitempty"`
		Type   string `json:"type"`
		Engine string `json:"engine,omitempty"`
		ExitID string `json:"exit_node_id,omitempty"`
	}
	report := struct {
		Subscriptions []string   `json:"subscriptions"`
		Default       string     `json:"default_subscription,omitempty"`
		Routes        []routeRow `json:"routes"`
	}{}

	for _, rec := range records {
		report.Subscriptions = append(report.Subscriptions, rec.Name)
	}
	if rec, ok := st.defaultRecord(); ok {
		report.Default = rec.Name
	}
	entries, err := allRoutes(st)
	if err != nil {
		return err
	}
	for _, e := range entries {
		report.Routes = append(report.Routes, routeRow{
			Ref:    e.Ref.String(),
			Name:   e.Name,
			Type:   e.Type,
			Engine: e.Engine,
			ExitID: e.ExitID,
		})
	}

	if asJSON {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(w, string(data))
		return err
	}

	if len(report.Subscriptions) == 0 {
		fmt.Fprintf(w, "subscriptions: none (%v)\n", errNoSubscriptions)
	} else {
		defaultName := report.Default
		if defaultName == "" {
			defaultName = "-"
		}
		fmt.Fprintf(w, "subscriptions: %s (default: %s)\n",
			strings.Join(report.Subscriptions, ", "), defaultName)
	}
	if len(report.Routes) == 0 {
		fmt.Fprintln(w, "routes: none")
		return nil
	}
	fmt.Fprintln(w, "routes:")
	for _, r := range report.Routes {
		engine := ""
		if r.Engine != "" {
			engine = " engine=" + r.Engine
		}
		exit := ""
		if r.ExitID != "" {
			exit = " exit=" + r.ExitID
		}
		name := r.Name
		if name == "" {
			name = r.Type
		}
		fmt.Fprintf(w, "  %-22s %-20s %s%s%s\n", r.Ref, name, r.Type, engine, exit)
	}
	return nil
}

func printSessionStatus(w io.Writer, sess *clientSession, withRates bool) {
	if sess == nil {
		return
	}
	mux := sess.currentMux()
	if mux == nil {
		fmt.Fprintln(w, "status: not started")
		return
	}
	report := buildSessionReport(sess, mux, withRates)
	interactive := isTerminal(os.Stdout) && w == os.Stdout
	lines := renderSessionReport(report)
	if interactive && withRates {

		sess.statusMu.Lock()
		prev := sess.statusLines
		sess.statusLines = len(lines)
		sess.statusMu.Unlock()
		if prev > 0 {
			fmt.Fprintf(w, "\x1b[%dA", prev)
		}
		for _, line := range lines {
			fmt.Fprintf(w, "\x1b[2K%s\n", line)
		}

		for i := len(lines); i < prev; i++ {
			fmt.Fprint(w, "\x1b[2K\n")
		}
		return
	}
	for _, line := range lines {
		fmt.Fprintln(w, line)
	}
}

func buildSessionReport(sess *clientSession, mux multiplexing.StreamMultiplexer, withRates bool) statusReport {
	snap := status.Build(mux, sess.single)
	report := statusReport{
		Mode:     snap.Mode,
		Subflows: snap.Subflows,
		At:       time.Now().Format(time.RFC3339),
	}
	if withRates {
		agg := sess.statsAggregator()
		if agg != nil {
			stats := agg.Update(walkLayers(mux))
			report.Rates = stats.Rates
			report.Overall = stats.Overall
		}
	}
	report.Idle = sessionIdleView(sess)
	return report
}

func renderSessionReport(report statusReport) []string {
	head := fmt.Sprintf("mode=%s", report.Mode)
	if len(report.Subflows) > 0 {
		head += fmt.Sprintf(" tubes=%d", len(report.Subflows))
	}
	lines := make([]string, 0, len(report.Subflows)+3)
	lines = append(lines, head)
	for _, sf := range report.Subflows {
		line := fmt.Sprintf("  %-22s %-10s", sf.Name, sf.State)
		if sf.Engine != "" {
			line += " engine=" + sf.Engine
		}
		if sf.RTTMs > 0 {
			line += fmt.Sprintf(" rtt=%dms", sf.RTTMs)
		}
		line += fmt.Sprintf(" tx=%s rx=%s", humanRate(sf.TxBps), humanRate(sf.RxBps))
		if sf.IdleMs > 0 {
			line += fmt.Sprintf(" idle=%s", (time.Duration(sf.IdleMs) * time.Millisecond).Round(time.Second))
		}
		if sf.LastError != "" {
			line += " error=" + sf.LastError
		}
		lines = append(lines, line)
	}
	if report.Overall.NetworkSent > 0 || report.Overall.NetworkRecv > 0 {
		line := fmt.Sprintf("  total tx=%s rx=%s efficiency=%.0f%%",
			humanRate(int64(report.Rates.WireSentBPS)),
			humanRate(int64(report.Rates.WireRecvBPS)),
			report.Overall.Efficiency()*100)
		if report.Idle != nil && report.Idle.State != "" {
			line += " idle=" + report.Idle.State
		}
		lines = append(lines, line)
	}
	return lines
}

func (s *clientSession) runStatus(ctx context.Context) {
	if s.opts == nil || s.opts.statsEvery <= 0 {
		return
	}
	interactive := isTerminal(os.Stdout)
	ticker := time.NewTicker(s.opts.statsEvery)
	defer ticker.Stop()

	printSessionStatus(os.Stdout, s, true)
	for {
		select {
		case <-ctx.Done():
			if interactive {
				fmt.Fprintln(os.Stdout)
			}
			return
		case <-ticker.C:
			printSessionStatus(os.Stdout, s, true)
		}
	}
}

func sessionIdleView(sess *clientSession) *idleView {
	if sess == nil {
		return nil
	}
	sess.mu.Lock()
	rt := sess.rt
	sess.mu.Unlock()
	if rt == nil {
		return nil
	}
	stats := rt.IdleStats()
	return &idleView{State: stats.State, IdleFor: stats.IdleFor}
}

func walkLayers(mux multiplexing.StreamMultiplexer) []transport.Layer {
	if tel, ok := mux.(transport.Telemetry); ok {
		return tel.WalkLayers()
	}
	return nil
}

func humanRate(bytesPerSec int64) string {
	if bytesPerSec <= 0 {
		return "-"
	}
	const unit = 1024
	suffixes := []string{"B/s", "KiB/s", "MiB/s", "GiB/s", "TiB/s"}
	value := float64(bytesPerSec)
	i := 0
	for value >= unit && i < len(suffixes)-1 {
		value /= unit
		i++
	}
	if i == 0 {
		return fmt.Sprintf("%.0f %s", value, suffixes[i])
	}
	return fmt.Sprintf("%.1f %s", value, suffixes[i])
}

func isTerminal(f *os.File) bool {
	return fileIsTerminal(f)
}
