package runtime

import (
	"log"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/dnsproxy"
	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/runtime/muxproxy"
)

func ComputeBypassHosts(s *app.Settings, rt *app.Runtime) []string {
	eff := s.EffectiveAdvanced()
	bypass := append([]string{}, eff.StringSlice("tun_bypass", nil)...)
	bypass = append(bypass, rt.BypassHosts...)
	if rt.ConnectedIPs != nil {
		if extra := rt.ConnectedIPs(); len(extra) > 0 {
			log.Printf("tun: transport reports %d connected peer IPs: %v",
				len(extra), extra)
			bypass = append(bypass, extra...)
		}
	}
	return DedupStrings(bypass)
}

func DedupStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

func AttachMuxForTUN(mux multiplexing.StreamMultiplexer) {
	muxproxy.SetMux(mux, app.IPv4Only)
}

func AttachFilterForTUN(filter *geofilter.Filter) {
	muxproxy.SetGeoFilter(filter, false)
}

func DetachMuxForTUN(mux multiplexing.StreamMultiplexer) {
	muxproxy.ClearIf(mux)
}

type DNSSettings struct {
	Enabled bool

	Upstreams []string

	DoHHost string
	DoHPath string

	BlockQuic bool
}

func DNSSettingsFrom(s *app.Settings) DNSSettings {
	eff := s.EffectiveAdvanced()
	def := DNSSettings{
		Enabled:   true,
		Upstreams: eff.StringSlice("tun_dns", []string{"1.1.1.1:53", "8.8.8.8:53"}),
		DoHHost:   eff.String("dns_doh_host", "dns.google"),
		DoHPath:   eff.String("dns_doh_path", "/dns-query"),
		BlockQuic: eff.Bool("block_quic", false),
	}
	if !eff.Bool("dns_intercept", true) {
		def.Enabled = false
	}
	return def
}

func AttachDNSForTUN(filter *geofilter.Filter, mux multiplexing.StreamMultiplexer, cfg DNSSettings) *dnsproxy.Handler {
	if !cfg.Enabled {
		muxproxy.SetBlockQuic(cfg.BlockQuic)
		return nil
	}
	handler := dnsproxy.New()
	handler.SetFilter(filter)
	handler.SetMux(mux)
	if len(cfg.Upstreams) > 0 {
		handler.SetUpstreams(cfg.Upstreams)
	}
	handler.SetDoH(cfg.DoHHost, cfg.DoHPath)

	muxproxy.SetDNSInterceptor(handler)
	muxproxy.SetNameLookup(handler.LookupName)
	muxproxy.SetBlockQuic(cfg.BlockQuic)
	return handler
}

func DetachDNSForTUN(handler *dnsproxy.Handler) {
	if handler == nil {
		return
	}
	muxproxy.ClearDNSInterceptor(handler)
	muxproxy.SetNameLookup(nil)
	muxproxy.SetBlockQuic(false)
}
