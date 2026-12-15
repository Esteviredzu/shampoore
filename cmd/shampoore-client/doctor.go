package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/netdial"
)

type doctorCheck struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
	Hint   string `json:"hint,omitempty"`
}

func cmdDoctor(args []string) int {
	var asJSON bool
	if _, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.BoolVar(&asJSON, "json", false, "print JSON")
	}); err != nil {
		return 2
	}
	checks := runDoctor()
	failed := 0
	for _, c := range checks {
		if !c.OK {
			failed++
		}
	}
	if asJSON {
		data, err := json.MarshalIndent(checks, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "doctor: %v\n", err)
			return 1
		}
		fmt.Println(string(data))
		if failed > 0 {
			return 1
		}
		return 0
	}
	fmt.Printf("shampoore-client %s\n", versionString())
	for _, c := range checks {
		mark := "ok  "
		if !c.OK {
			mark = "FAIL"
		}
		line := fmt.Sprintf("[%s] %-22s %s", mark, c.Name, c.Detail)
		fmt.Println(strings.TrimRight(line, " "))
		if !c.OK && c.Hint != "" {
			fmt.Printf("       -> %s\n", c.Hint)
		}
	}
	if failed > 0 {
		fmt.Printf("\n%d check(s) failed\n", failed)
		return 1
	}
	fmt.Println("\nall checks passed")
	return 0
}

func runDoctor() []doctorCheck {
	var checks []doctorCheck
	add := func(name string, ok bool, detail, hint string) {
		checks = append(checks, doctorCheck{Name: name, OK: ok, Detail: detail, Hint: hint})
	}

	dir, err := configDir()
	if err != nil {
		add("config dir", false, err.Error(), "set SHAMPOORE_CONFIG_DIR to a writable directory")
	} else {
		add("config dir", true, dir, "")
	}

	path, err := storePath()
	switch {
	case err != nil:
		add("subscriptions file", false, err.Error(), "set SHAMPOORE_SUBSCRIPTIONS or fix the config dir")
	default:
		st, loadErr := loadStore(path)
		if loadErr != nil {
			add("subscriptions file", false, loadErr.Error(),
				"the file is unparsable; fix it by hand, the client will not overwrite it")
		} else {
			records := st.list()
			detail := fmt.Sprintf("%s (%d saved)", path, len(records))
			if def, ok := st.defaultRecord(); ok {
				detail += ", default " + def.Name
			}
			add("subscriptions file", true, detail, "")
			if len(records) > 0 {
				if _, routeErr := allRoutes(st); routeErr != nil {
					add("route decoding", false, routeErr.Error(), "re-add the affected subscription")
				} else {
					add("route decoding", true, "all bundles decoded", "")
				}
			}
		}
	}

	siteInfo, siteErr := os.Stat(siteCatalogFile)
	ipInfo, ipErr := os.Stat(ipCatalogFile)
	switch {
	case siteErr == nil && ipErr == nil:
		add("catalogs", true, fmt.Sprintf("%s (%s), %s (%s) in the working directory",
			siteCatalogFile, humanBytes(siteInfo.Size()),
			ipCatalogFile, humanBytes(ipInfo.Size())), "")
	case siteErr == nil || ipErr == nil:
		add("catalogs", false, "only one of geosite.dat / geoip.dat is present",
			"download both, or compile a profile that needs neither")
	default:
		add("catalogs", true, "not in the working directory (rules with geosite:/geoip: need them)",
			"")
	}

	if netdial.EnableTUNMarker() {
		netdial.SetMarker(0)
		add("SO_MARK", true, "policy routing available", "")
	} else {
		add("SO_MARK", false, "not permitted; TUN falls back to legacy /32 routes",
			"run as root or grant CAP_NET_ADMIN for policy routing")
	}

	if _, err := os.Stat("/dev/net/tun"); err == nil {
		add("/dev/net/tun", true, "present", "")
	} else {
		add("/dev/net/tun", false, "missing; --mode tun will not work",
			"load the tun module (modprobe tun) or use --mode socks")
	}

	if os.Geteuid() == 0 {
		add("privileges", true, "root; --mode tun is available", "")
	} else {
		add("privileges", true, "unprivileged; --mode socks works, --mode tun needs root", "")
	}

	descriptors := len(app.AllDescriptors())
	if descriptors > 0 {
		add("transports", true, fmt.Sprintf("%d registered (see \"transports\")", descriptors), "")
	} else {
		add("transports", false, "no transports linked into this binary",
			"rebuild with internal/transport/all/client imported")
	}

	home, _ := os.UserHomeDir()
	if home != "" {
		add("vpn helpers", true, "ip route/rule are used for --mode tun", "")
	}
	_ = filepath.Join
	return checks
}
