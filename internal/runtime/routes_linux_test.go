//go:build linux && !android

package runtime

import (
	"errors"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/netdial"
)

type recordedCommand struct {
	name string
	args []string
}

func recordCommands(t *testing.T, defaultOutput string) (*[]recordedCommand, func()) {
	t.Helper()
	var cmds []recordedCommand
	oldRun, oldOut := runCommand, outputCommand
	runCommand = func(name string, args ...string) error {
		cmds = append(cmds, recordedCommand{name: name, args: append([]string(nil), args...)})
		return nil
	}
	outputCommand = func(name string, args ...string) (string, error) {
		cmds = append(cmds, recordedCommand{name: name, args: append([]string(nil), args...)})
		return defaultOutput, nil
	}
	return &cmds, func() {
		runCommand = oldRun
		outputCommand = oldOut
	}
}

func commandString(c recordedCommand) string {
	return c.name + " " + strings.Join(c.args, " ")
}

func hasCommand(cmds []recordedCommand, want string) bool {
	for _, c := range cmds {
		if commandString(c) == want {
			return true
		}
	}
	return false
}

func testRouteConfig() TUNConfig {
	return TUNConfig{
		Name:        "shampoore0",
		MTU:         1500,
		Inet4:       "172.19.0.1/30",
		AutoRoute:   true,
		BypassHosts: []string{"1.2.3.4"},
		DNSServers:  []string{"1.1.1.1:53"},
		ConnectedIPs: func() []string {
			return []string{"5.6.7.8"}
		},
	}
}

func TestPolicyRoutingUsesMarkAndDedicatedTable(t *testing.T) {
	cmds, restore := recordCommands(t, "default via 192.168.1.1 dev wlan0 metric 600\n")
	defer restore()
	netdial.SetMarker(netdial.TUNMark)
	t.Cleanup(func() { netdial.SetMarker(0) })

	mgr := newRouteManager(testRouteConfig())
	mgr.policy = true
	if err := mgr.apply(); err != nil {
		t.Fatalf("apply: %v", err)
	}

	wantTable := "21320"
	if !hasCommand(*cmds, "ip route replace default dev shampoore0 metric 1 table "+wantTable) {
		t.Fatalf("missing TUN table default; commands=%v", cmds)
	}
	if !hasCommand(*cmds, "ip rule add fwmark 21320 lookup main pref 90") {
		t.Fatalf("missing marked rule; commands=%v", cmds)
	}
	if !hasCommand(*cmds, "ip rule add lookup 21320 pref 100") {
		t.Fatalf("missing tun table rule; commands=%v", cmds)
	}

	for _, c := range *cmds {
		if strings.HasPrefix(commandString(c), "ip route replace 1.2.3.4/32") ||
			strings.HasPrefix(commandString(c), "ip route replace 5.6.7.8/32") {
			t.Fatalf("policy routing installed a stale /32 route: %s", commandString(c))
		}
	}
}

func TestLegacyRoutingReplacesBypassAndTracksOwnership(t *testing.T) {
	cmds, restore := recordCommands(t, "default via 192.168.1.1 dev wlan0 metric 600\n")
	defer restore()

	mgr := newRouteManager(testRouteConfig())
	mgr.policy = false
	if err := mgr.apply(); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !hasCommand(*cmds, "ip route replace 1.2.3.4/32 via 192.168.1.1 dev wlan0") {
		t.Fatalf("missing bypass route; commands=%v", cmds)
	}
	if !hasCommand(*cmds, "ip route replace default dev shampoore0 metric 1") {
		t.Fatalf("missing default route; commands=%v", cmds)
	}

	outputCommand = func(string, ...string) (string, error) {
		return "default via 10.0.0.1 dev wwan0 metric 600\n", nil
	}
	if err := mgr.apply(); err != nil {
		t.Fatalf("second apply: %v", err)
	}
	if !hasCommand(*cmds, "ip route replace 1.2.3.4/32 via 10.0.0.1 dev wwan0") {
		t.Fatalf("bypass route was not moved to the new gateway; commands=%v", cmds)
	}

	mgr.stop()
	if !hasCommand(*cmds, "ip route del 1.2.3.4/32") {
		t.Fatalf("owned bypass route was not removed; commands=%v", cmds)
	}
}

func TestGetOriginalDefaultRouteParsesFirstLine(t *testing.T) {
	_, restore := recordCommands(t, "default via 192.168.1.1 dev wlan0 metric 600\ndefault via 10.0.0.1 dev wwan0 metric 700\n")
	defer restore()

	got, err := getOriginalDefaultRoute()
	if err != nil {
		t.Fatalf("getOriginalDefaultRoute: %v", err)
	}
	if got.gateway != "192.168.1.1" || got.device != "wlan0" {
		t.Fatalf("route = %+v", got)
	}
}

func TestGetOriginalDefaultRouteRejectsEmpty(t *testing.T) {
	_, restore := recordCommands(t, "\n")
	defer restore()
	if _, err := getOriginalDefaultRoute(); err == nil {
		t.Fatal("empty default route must fail")
	}
}

func TestApplyLegacyRequiresBypass(t *testing.T) {
	_, restore := recordCommands(t, "default via 192.168.1.1 dev wlan0 metric 600\n")
	defer restore()
	cfg := testRouteConfig()
	cfg.BypassHosts = nil
	cfg.ConnectedIPs = nil
	cfg.DNSServers = nil
	mgr := newRouteManager(cfg)
	mgr.policy = false
	if err := mgr.apply(); err == nil {
		t.Fatal("legacy routing without bypass IPs must fail")
	}
}

func TestIsExistsError(t *testing.T) {
	if !isExistsError(errors.New("RTNETLINK answers: File exists")) {
		t.Fatal("File exists must be recognised")
	}
	if isExistsError(errors.New("permission denied")) {
		t.Fatal("permission denied is not an exists error")
	}
}
