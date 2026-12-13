//go:build linux && !android

package runtime

import (
	"context"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
)

func dnsEnabledForTUN(s *app.Settings) bool {
	return DNSSettingsFrom(s).Enabled
}

func StartClientTUN(
	ctx context.Context,
	s *app.Settings,
	rt *app.Runtime,
	mux multiplexing.StreamMultiplexer,
	filter *geofilter.Filter,
) error {
	eff := s.EffectiveAdvanced()
	tunCfg := TUNConfig{
		Name:         eff.String("tun_name", "shampoore0"),
		MTU:          eff.Int("tun_mtu", 1500),
		Inet4:        eff.String("tun_inet4", "172.19.0.1/30"),
		AutoRoute:    eff.Bool("tun_auto_route", true),
		BypassHosts:  ComputeBypassHosts(s, rt),
		DNSServers:   eff.StringSlice("tun_dns", []string{"1.1.1.1:53", "8.8.8.8:53"}),
		ConnectedIPs: rt.ConnectedIPs,
		InterceptDNS: dnsEnabledForTUN(s),
	}
	AttachMuxForTUN(mux)
	if filter != nil {
		AttachFilterForTUN(filter)
	}
	dns := AttachDNSForTUN(filter, mux, DNSSettingsFrom(s))
	defer DetachDNSForTUN(dns)

	err := StartTUN(ctx, tunCfg, mux)
	DetachMuxForTUN(mux)
	return err
}
