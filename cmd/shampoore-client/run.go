package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/netdial"
	"github.com/Esteviredzu/shampoore/internal/shrules"
	"github.com/Esteviredzu/shampoore/internal/socks5"
)

const runUsageText = `usage: shampoore-client run [flags]

route selection (no guessing when it is ambiguous):
  -s NAME     subscription name; defaults to "subscriptions use" or the only one
  -n INDEX    route number inside the subscription (see "routes")
  -c SOURCE   ad-hoc file, JSON or shampoore:// bundle; skips subscriptions.json

mode:
  --mode socks|tun        default: socks (works without root)
  --socks-listen ADDR     default: 127.0.0.1:1080

tun (only with --mode tun):
  --tun-name NAME         default: shampoore0
  --tun-mtu N             default: 1500
  --tun-inet4 CIDR        default: 172.19.0.1/30
  --no-auto-route         do not install the default route
  --tun-bypass LIST       comma-separated hosts/IPs that bypass the tunnel

rules:
  --rules PATH            rule file to apply; .shrules or a text profile
                          (repeatable, default: no filtering)

dns:
  --dns / --no-dns        intercept and tunnel DNS (default: on)
  --doh-host HOST         default: dns.google
  --doh-path PATH         default: /dns-query
  --dns-upstream LIST     default: 1.1.1.1:53,8.8.8.8:53
  --block-quic            block UDP/443 (default: off)

runtime:
  --stats-interval DUR    default: 5s on a terminal, 0 otherwise
  --health-probe          probe the exit node (default: off, like mobile)
  --log-file PATH         append transport logs to PATH
  --verbose               debug logs
  --mux-flush-ms N        override the multiplexer flush interval

signals: SIGHUP re-reads rules and re-notifies the network change,
         SIGUSR1 dumps status+health, SIGINT/SIGTERM stop cleanly.
`

type runOptions struct {
	configPath   string
	subName      string
	routeIndex   int
	mode         string
	socksListen  string
	tunName      string
	tunMTU       int
	tunInet      string
	noAutoRoute  bool
	tunBypass    string
	rules        stringList
	dnsIntercept bool
	dohHost      string
	dohPath      string
	dnsUpstreams string
	blockQUIC    bool
	verbose      bool
	statsEvery   time.Duration
	healthProbe  bool
	muxFlushMs   int
	logFile      string
}

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(value string) error {
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			*s = append(*s, item)
		}
	}
	return nil
}

func parseMode(raw string) (app.Mode, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "socks", "socks5":
		return app.ModeSOCKS5, true
	case "tun", "vpn":
		return app.ModeTUN, true
	}
	return "", false
}

func runConnect(args []string) int {
	var opts runOptions
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.StringVar(&opts.configPath, "c", "", "ad-hoc config file or shampoore:// link")
	fs.StringVar(&opts.subName, "s", "", "subscription name")
	fs.IntVar(&opts.routeIndex, "n", 0, "route number inside the subscription")
	fs.StringVar(&opts.mode, "mode", "socks", "mode: socks | tun")
	fs.StringVar(&opts.mode, "m", "socks", "alias for --mode")
	fs.StringVar(&opts.socksListen, "socks-listen", "127.0.0.1:1080", "SOCKS5 listen address")
	fs.StringVar(&opts.tunName, "tun-name", "shampoore0", "TUN interface name")
	fs.IntVar(&opts.tunMTU, "tun-mtu", 1500, "TUN MTU")
	fs.StringVar(&opts.tunInet, "tun-inet4", "172.19.0.1/30", "TUN IPv4 address/prefix")
	fs.BoolVar(&opts.noAutoRoute, "no-auto-route", false, "do not install the default route through the TUN")
	fs.StringVar(&opts.tunBypass, "tun-bypass", "", "comma-separated hosts/IPs that bypass the tunnel")
	fs.Var(&opts.rules, "rules", "rule file to apply: .shrules or a text profile (repeatable)")
	fs.BoolVar(&opts.dnsIntercept, "dns", true, "intercept and tunnel DNS")
	fs.BoolVar(&opts.blockQUIC, "block-quic", false, "block UDP/443 (QUIC)")
	fs.StringVar(&opts.dohHost, "doh-host", "dns.google", "DoH host")
	fs.StringVar(&opts.dohPath, "doh-path", "/dns-query", "DoH path")
	fs.StringVar(&opts.dnsUpstreams, "dns-upstream", "1.1.1.1:53,8.8.8.8:53", "plaintext resolvers")
	fs.BoolVar(&opts.verbose, "verbose", false, "debug logs")
	fs.DurationVar(&opts.statsEvery, "stats-interval", defaultStatusInterval(), "status refresh interval (0 disables)")
	fs.BoolVar(&opts.healthProbe, "health-probe", false, "probe the exit node through the tunnel")
	fs.IntVar(&opts.muxFlushMs, "mux-flush-ms", 0, "multiplexer flush interval in milliseconds")
	fs.StringVar(&opts.logFile, "log-file", "", "append transport logs to PATH")
	noDNS := fs.Bool("no-dns", false, "disable DNS interception")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, runUsageText)
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *noDNS {
		opts.dnsIntercept = false
	}

	mode, ok := parseMode(opts.mode)
	if !ok {
		fmt.Fprintf(os.Stderr, "mode: invalid %q (want socks|tun)\n", opts.mode)
		return 2
	}

	settings, label, err := loadRunSettings(&opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "run: %v\n", err)
		return 1
	}

	advanced := settings.Advanced
	if advanced == nil {
		advanced = app.NewValues()
	}
	advanced["socks5_listen"] = socks5.NormalizeListen(opts.socksListen)
	advanced["tun_name"] = opts.tunName
	advanced["tun_mtu"] = opts.tunMTU
	advanced["tun_inet4"] = opts.tunInet
	advanced["tun_auto_route"] = !opts.noAutoRoute
	advanced["dns_intercept"] = opts.dnsIntercept
	advanced["dns_doh_host"] = opts.dohHost
	advanced["dns_doh_path"] = opts.dohPath
	advanced["block_quic"] = opts.blockQUIC
	advanced["tun_dns"] = opts.dnsUpstreams
	if opts.muxFlushMs > 0 {
		advanced["mux_flush_ms"] = opts.muxFlushMs
	}
	if extra := splitList(opts.tunBypass); len(extra) > 0 {
		advanced["tun_bypass"] = extra
	}
	settings.Advanced = advanced

	if mode == app.ModeTUN && os.Geteuid() != 0 {
		log.Printf("run: --mode tun usually needs root; re-run with sudo (or grant CAP_NET_ADMIN)")
	}

	lg := logging.New("client", opts.verbose)
	if opts.logFile != "" {
		sink, err := openLogFile(opts.logFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "run: %v\n", err)
			return 1
		}
		defer sink.Close()
		lg.AddSink(sink)
	}
	netdial.InstallDefaultDialers()

	filter, err := buildRunFilter(opts.rules)
	if err != nil {
		fmt.Fprintf(os.Stderr, "run: %v\n", err)
		return 1
	}
	for _, line := range describeRuleFiles(opts.rules) {
		lg.Info("client: rules ", line)
	}
	if !filter.Active() {
		lg.Info("client: no --rules given; all traffic follows the tunnel")
	}

	ctx, cancel := signal.NotifyContext(contextBackground(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if mode == app.ModeTUN {
		if netdial.EnableTUNMarker() {
			defer netdial.SetMarker(0)
		} else {
			log.Printf("client: SO_MARK is not permitted; using legacy /32 bypass routes")
		}
	}

	sess, err := newClientSession(ctx, cancel, settings, mode, filter, lg, &opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "run: %v\n", err)
		return 1
	}
	defer sess.shutdown()

	handleSignals(ctx, sess, filter, opts.rules, lg)

	fmt.Printf("client: %s up (route %s)\n", sess.modeLabel(), describeRoute(label, opts.routeIndex, opts.configPath))
	sess.serve(ctx)
	return 0
}

func describeRoute(sub string, index int, configPath string) string {
	if strings.TrimSpace(configPath) != "" {
		return "ad-hoc"
	}
	if sub == "" {
		return "default"
	}
	if index <= 0 {
		return sub
	}
	return fmt.Sprintf("%s #%d", sub, index)
}

func loadRunSettings(opts *runOptions) (*app.Settings, string, error) {
	if path := strings.TrimSpace(opts.configPath); path != "" {
		s, err := app.ParseSource(path)
		if err != nil {
			return nil, "", fmt.Errorf("config %q: %w", path, err)
		}
		return s, "", nil
	}
	st, err := openStore()
	if err != nil {
		return nil, "", err
	}
	name, err := pickSubscription(st, opts.subName)
	if err != nil {
		return nil, "", err
	}
	rec, _ := st.find(name)
	entries, err := routesOf(rec)
	if err != nil {
		return nil, "", err
	}
	index := opts.routeIndex
	if index == 0 {

		if len(entries) != 1 {
			return nil, "", fmt.Errorf(
				"subscription %q has %d routes; pick one with -n (see \"routes %s\")",
				rec.Name, len(entries), rec.Name)
		}
		index = 1
	}
	if index > len(entries) {
		return nil, "", fmt.Errorf("route -n %d is out of range: subscription %q has %d route(s)",
			index, rec.Name, len(entries))
	}
	return entries[index-1].Settings, rec.Name, nil
}

func pickSubscription(st *subscriptionStore, explicit string) (string, error) {
	records := st.list()
	if len(records) == 0 {
		return "", errNoSubscriptions
	}
	if name := strings.TrimSpace(explicit); name != "" {
		if _, ok := st.find(name); !ok {
			return "", fmt.Errorf("subscription %q not found (have: %s)",
				name, strings.Join(recordNames(records), ", "))
		}
		return name, nil
	}
	if rec, ok := st.defaultRecord(); ok {
		return rec.Name, nil
	}
	if len(records) == 1 {
		return records[0].Name, nil
	}
	return "", fmt.Errorf("several subscriptions saved; pass -s <name> or run \"subscriptions use <name>\" (have: %s)",
		strings.Join(recordNames(records), ", "))
}

func buildRunFilter(paths []string) (*geofilter.Filter, error) {
	filter := geofilter.NewFilter(shrules.DefaultActionForRole("client"))
	if len(paths) == 0 {
		return filter, nil
	}
	if err := filter.LoadFiles(paths); err != nil {
		return nil, fmt.Errorf("%w\n  compile a text profile with:\n"+
			"    shampoore-client rules compile --in rules.txt --out rules.shrules --catalog .", err)
	}
	return filter, nil
}

func splitList(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseRouteIndex(raw string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("route number must be a positive integer")
	}
	return n, nil
}
