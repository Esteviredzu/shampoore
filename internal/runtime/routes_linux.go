//go:build linux && !android

package runtime

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/netdial"
)

const (
	tunTable          = 0x5348
	tunRulePrefMarked = 90
	tunRulePrefTun    = 100

	routeRefreshDebounce = 250 * time.Millisecond
)

type originalRoute struct {
	gateway string
	device  string
}

type routeEntry struct {
	gateway string
	device  string
}

var (
	runCommand    = run
	outputCommand = func(name string, args ...string) (string, error) {
		out, err := exec.Command(name, args...).Output()
		return string(out), err
	}
	systemResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			return netdial.DialContext(ctx, "udp", address)
		},
	}
)

type routeManager struct {
	cfg      TUNConfig
	resolver *net.Resolver
	policy   bool

	mu      sync.Mutex
	applyMu sync.Mutex
	owned   map[string]routeEntry
	monitor *exec.Cmd
	timer   *time.Timer
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func newRouteManager(cfg TUNConfig) *routeManager {
	return &routeManager{
		cfg:      cfg,
		resolver: newResolver(cfg.DNSServers),
		owned:    make(map[string]routeEntry),
		stopCh:   make(chan struct{}),
	}
}

func (m *routeManager) start(ctx context.Context) error {
	m.policy = m.cfg.AutoRoute && netdial.MarkerEnabled()
	if err := m.ensureLink(); err != nil {
		return err
	}
	if err := m.apply(); err != nil {
		return err
	}
	m.startMonitor(ctx)
	return nil
}

func (m *routeManager) ensureLink() error {
	if err := runCommand("ip", "addr", "add", m.cfg.Inet4, "dev", m.cfg.Name); err != nil && !isExistsError(err) {
		return fmt.Errorf("addr add: %w", err)
	}
	if err := runCommand("ip", "link", "set", m.cfg.Name, "up"); err != nil {
		return fmt.Errorf("link up: %w", err)
	}
	if m.cfg.MTU > 0 {
		if err := runCommand("ip", "link", "set", m.cfg.Name, "mtu", strconv.Itoa(m.cfg.MTU)); err != nil {
			return fmt.Errorf("link mtu: %w", err)
		}
	}
	return nil
}

func (m *routeManager) apply() error {
	orig, err := getOriginalDefaultRoute()
	if err != nil {
		return fmt.Errorf("get original default route: %w", err)
	}
	log.Printf("tun: original default route: via %s dev %s", orig.gateway, orig.device)

	bypass := m.resolveBypass()
	if len(bypass) > 0 {
		log.Printf("tun: bypass hosts -> %d IP(s): %v", len(bypass), bypass)
	}

	if !m.cfg.AutoRoute {
		return nil
	}
	if m.policy {
		return m.applyPolicy(orig)
	}
	return m.applyLegacy(orig, bypass)
}

func (m *routeManager) applyPolicy(orig originalRoute) error {
	if err := runCommand("ip", "route", "replace", "default", "dev", m.cfg.Name,
		"metric", "1", "table", strconv.Itoa(tunTable)); err != nil {
		return fmt.Errorf("policy tun default: %w", err)
	}
	if err := addRule("fwmark", strconv.Itoa(netdial.TUNMark),
		"lookup", "main", "pref", strconv.Itoa(tunRulePrefMarked)); err != nil {
		return fmt.Errorf("policy marked rule: %w", err)
	}
	if err := addRule("lookup", strconv.Itoa(tunTable),
		"pref", strconv.Itoa(tunRulePrefTun)); err != nil {
		return fmt.Errorf("policy tun rule: %w", err)
	}
	log.Printf("tun: policy routing via fwmark %d (physical %s dev %s)", netdial.TUNMark, orig.gateway, orig.device)
	return nil
}

func (m *routeManager) applyLegacy(orig originalRoute, bypass []string) error {
	if len(bypass) == 0 {
		return fmt.Errorf("tun: no bypass IPs resolved")
	}

	desired := make(map[string]struct{}, len(bypass))
	for _, ip := range bypass {
		cidr := ip + "/32"
		if err := runCommand("ip", "route", "replace", cidr, "via", orig.gateway, "dev", orig.device); err != nil {
			log.Printf("tun: bypass %s failed: %v", cidr, err)
			continue
		}
		desired[cidr] = struct{}{}
		m.mu.Lock()
		m.owned[cidr] = routeEntry{gateway: orig.gateway, device: orig.device}
		m.mu.Unlock()
	}

	m.mu.Lock()
	for cidr := range m.owned {
		if _, ok := desired[cidr]; ok {
			continue
		}
		_ = runCommand("ip", "route", "del", cidr)
		delete(m.owned, cidr)
	}
	m.mu.Unlock()

	if err := runCommand("ip", "route", "replace", "default", "dev", m.cfg.Name, "metric", "1"); err != nil {
		return fmt.Errorf("default route replace: %w", err)
	}
	log.Printf("tun: default route now via %s", m.cfg.Name)
	return nil
}

func (m *routeManager) resolveBypass() []string {
	hosts := append([]string(nil), m.cfg.BypassHosts...)
	if m.cfg.ConnectedIPs != nil {
		hosts = append(hosts, m.cfg.ConnectedIPs()...)
	}

	if !m.cfg.InterceptDNS || !m.policy {
		for _, dns := range m.cfg.DNSServers {
			host, _, err := net.SplitHostPort(dns)
			if err != nil {
				continue
			}
			hosts = append(hosts, host)
		}
	}
	return resolveHosts(m.resolver, hosts)
}

func (m *routeManager) startMonitor(ctx context.Context) {
	cmd := exec.CommandContext(ctx, "ip", "monitor", "route", "link")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		log.Printf("tun: route monitor unavailable: %v", err)
		return
	}
	if err := cmd.Start(); err != nil {
		log.Printf("tun: route monitor failed: %v", err)
		return
	}
	m.mu.Lock()
	m.monitor = cmd
	m.mu.Unlock()
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.monitorLoop(stdout)
	}()
}

func (m *routeManager) monitorLoop(r io.Reader) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		select {
		case <-m.stopCh:
			return
		default:
		}
		m.scheduleRefresh()
	}
}

func (m *routeManager) scheduleRefresh() {
	m.mu.Lock()
	if m.timer != nil {
		m.timer.Stop()
	}
	m.timer = time.AfterFunc(routeRefreshDebounce, func() {
		m.applyMu.Lock()
		defer m.applyMu.Unlock()
		select {
		case <-m.stopCh:
			return
		default:
		}
		if err := m.apply(); err != nil {
			log.Printf("tun: route refresh failed: %v", err)
		}
	})
	m.mu.Unlock()
}

func (m *routeManager) stop() {
	close(m.stopCh)

	m.mu.Lock()
	if m.timer != nil {
		m.timer.Stop()
		m.timer = nil
	}
	monitor := m.monitor
	m.monitor = nil
	m.mu.Unlock()
	if monitor != nil && monitor.Process != nil {
		_ = monitor.Process.Kill()
	}
	m.wg.Wait()

	m.applyMu.Lock()
	m.applyMu.Unlock()

	log.Println("tun: restoring routes...")
	if m.policy {
		_ = runCommand("ip", "rule", "del", "fwmark", strconv.Itoa(netdial.TUNMark),
			"lookup", "main", "pref", strconv.Itoa(tunRulePrefMarked))
		_ = runCommand("ip", "rule", "del", "lookup", strconv.Itoa(tunTable),
			"pref", strconv.Itoa(tunRulePrefTun))
		_ = runCommand("ip", "route", "del", "default", "table", strconv.Itoa(tunTable))
	} else if m.cfg.AutoRoute {
		_ = runCommand("ip", "route", "del", "default", "dev", m.cfg.Name)
		m.mu.Lock()
		for cidr := range m.owned {
			_ = runCommand("ip", "route", "del", cidr)
		}
		m.owned = make(map[string]routeEntry)
		m.mu.Unlock()
	}
	_ = runCommand("ip", "link", "delete", m.cfg.Name)
	log.Println("tun: routes restored")
}

func addRule(args ...string) error {
	if err := runCommand("ip", append([]string{"rule", "add"}, args...)...); err != nil {
		if isExistsError(err) {
			return nil
		}
		return err
	}
	return nil
}

func isExistsError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "file exists") || strings.Contains(msg, "exists")
}

func getOriginalDefaultRoute() (originalRoute, error) {
	out, err := outputCommand("ip", "route", "show", "default")
	if err != nil {
		return originalRoute{}, err
	}
	line := strings.TrimSpace(out)
	if line == "" {
		return originalRoute{}, fmt.Errorf("no default route")
	}
	if idx := strings.IndexByte(line, '\n'); idx >= 0 {
		line = line[:idx]
	}
	fields := strings.Fields(line)
	var r originalRoute
	for i, f := range fields {
		switch f {
		case "via":
			if i+1 < len(fields) {
				r.gateway = fields[i+1]
			}
		case "dev":
			if i+1 < len(fields) {
				r.device = fields[i+1]
			}
		}
	}
	if r.gateway == "" || r.device == "" {
		return originalRoute{}, fmt.Errorf("cannot parse default route: %q", line)
	}
	return r, nil
}

func newResolver(dnsServers []string) *net.Resolver {
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		return netdial.DialContext(ctx, "udp", address)
	}
	if len(dnsServers) == 0 {
		return &net.Resolver{PreferGo: true, Dial: dial}
	}
	primary := dnsServers[0]
	return &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			return netdial.DialContext(ctx, "udp", primary)
		},
	}
}

func resolveHosts(resolver *net.Resolver, hosts []string) []string {
	seen := make(map[string]bool)
	var out []string

	for _, h := range hosts {
		h = strings.TrimSpace(h)
		if h == "" {
			continue
		}

		if ip := net.ParseIP(h); ip != nil {
			v4 := ip.To4()
			if v4 == nil {
				continue
			}
			s := v4.String()
			if seen[s] {
				continue
			}
			seen[s] = true
			out = append(out, s)
			log.Printf("tun: bypass %s (direct ip)", s)
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		ips, err := resolver.LookupIP(ctx, "ip4", h)
		cancel()

		if err != nil || len(ips) == 0 {
			log.Printf("tun: resolve %s via custom resolver failed: %v", h, err)
			ctx2, cancel2 := context.WithTimeout(context.Background(), 8*time.Second)
			ips, err = systemResolver.LookupIP(ctx2, "ip4", h)
			cancel2()
			if err != nil || len(ips) == 0 {
				log.Printf("tun: resolve %s via system resolver failed: %v", h, err)
				continue
			}
		}

		for _, ip := range ips {
			v4 := ip.To4()
			if v4 == nil {
				continue
			}
			s := v4.String()
			if seen[s] {
				continue
			}
			seen[s] = true
			out = append(out, s)
			log.Printf("tun: %s -> %s", h, s)
		}
	}
	return out
}

func run(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %v: %w (%s)",
			name, args, err, strings.TrimSpace(string(out)))
	}
	return nil
}
