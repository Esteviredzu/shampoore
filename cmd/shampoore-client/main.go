package main

import (
	"fmt"
	"os"
	"strings"

	_ "github.com/Esteviredzu/shampoore/internal/transport/all/client"
)

const usageText = `shampoore-client — tunnelling client (SOCKS5 or system TUN)

usage:
  shampoore-client                          # same as "status"
  shampoore-client run [flags]              # start the tunnel
  shampoore-client status [--json] [--watch] [--interval 5s]
  shampoore-client health [--json] [--watch]
  shampoore-client doctor
  shampoore-client transports [--json]
  shampoore-client routes [--json]
  shampoore-client bundle SUB#IDX [SUB#IDX...]

  shampoore-client subscriptions ls [NAME] [--json]
  shampoore-client subscriptions add <url|-|shampoore://...> [--name N]
  shampoore-client subscriptions show NAME [--json]
  shampoore-client subscriptions update [NAME] [--all]
  shampoore-client subscriptions rm NAME [--yes]
  shampoore-client subscriptions use NAME

  shampoore-client rules compile --in RULES --out RULES.shrules [--catalog DIR]

  shampoore-client version
  shampoore-client help [command]

State lives in the per-user config directory:
  $SHAMPOORE_CONFIG_DIR > $XDG_CONFIG_HOME/shampoore > ~/.config/shampoore
and falls back to the binary's directory for portable installs.
Subscriptions are kept in subscriptions.json. Rules are plain files you pass to
"run --rules" yourself; the client ships no built-in rule lists and never
downloads anything. Compile a text profile first:

  wget https://raw.githubusercontent.com/Loyalsoldier/v2ray-rules-dat/release/geosite.dat
  wget https://raw.githubusercontent.com/Loyalsoldier/v2ray-rules-dat/release/geoip.dat
  $EDITOR rules.txt
  shampoore-client rules compile --in rules.txt --out rules.shrules --catalog .
  shampoore-client run -n 1 --rules rules.shrules
`

func main() {
	os.Exit(dispatch(os.Args[1:]))
}

func dispatch(args []string) int {
	if len(args) == 0 {

		return cmdStatus(nil)
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "run":
		return runConnect(rest)
	case "status":
		return cmdStatus(rest)
	case "health":
		return cmdHealth(rest)
	case "doctor":
		return cmdDoctor(rest)
	case "transports":
		return cmdTransports(rest)
	case "routes":
		return cmdRoutes(rest)
	case "bundle":
		return cmdBundle(rest)
	case "subscriptions", "sub", "subs":
		return runSubscriptions(rest)
	case "add", "ls", "list", "show", "update", "rm", "del", "delete", "use":

		return runSubscriptions(append([]string{cmd}, rest...))
	case "rules":
		return runRules(rest)
	case "version", "-v", "--version":
		return cmdVersion()
	case "help", "-h", "--help":
		return cmdHelp(rest)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usageText)
		return 2
	}
}

func cmdHelp(args []string) int {
	if len(args) > 0 {
		switch args[0] {
		case "run":
			fmt.Print(runUsageText)
			return 0
		case "rules":
			fmt.Print(rulesUsage)
			return 0
		}
	}
	fmt.Print(usageText)
	return 0
}

func splitCommand(args []string, want ...string) ([]string, []string, bool) {
	if len(args) < len(want) {
		return nil, nil, false
	}
	for i, word := range want {
		if args[i] != word {
			return nil, nil, false
		}
	}
	return args[:len(want)], args[len(want):], true
}

func hasFlag(args []string, name string) bool {
	for _, arg := range args {
		if arg == name || strings.HasPrefix(arg, name+"=") {
			return true
		}
	}
	return false
}
