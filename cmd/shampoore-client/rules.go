package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

const (
	siteCatalogFile = "geosite.dat"
	ipCatalogFile   = "geoip.dat"
)

const rulesUsage = `usage: shampoore-client rules compile --in RULES --out RULES.shrules [--catalog DIR]

Compile a text rule file into the binary .shrules format the client loads.

  --in      text profile with one rule per line
            (block geosite:category-ads-all, bypass geoip:ru, proxy domain:x,
             bypass 1.2.3.4/24, ...)
  --out     destination .shrules file (overwritten)
  --catalog directory holding geosite.dat and geoip.dat (default: ".")

Download the catalogs yourself, for example:

  wget https://raw.githubusercontent.com/Loyalsoldier/v2ray-rules-dat/release/geosite.dat
  wget https://raw.githubusercontent.com/Loyalsoldier/v2ray-rules-dat/release/geoip.dat

Then use the artifact with:

  shampoore-client run -n 1 --rules rules.shrules
`

func runRules(args []string) int {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, rulesUsage)
		return 2
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "compile":
		return cmdRulesCompile(rest)
	case "help", "-h", "--help":
		fmt.Print(rulesUsage)
		return 0
	default:
		fmt.Fprintf(os.Stderr, "unknown rules command %q\n\n%s", cmd, rulesUsage)
		return 2
	}
}

func cmdRulesCompile(args []string) int {
	var (
		in      string
		out     string
		catalog string
	)
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.StringVar(&in, "in", "", "text rule file to compile")
		fs.StringVar(&out, "out", "", "destination .shrules file")
		fs.StringVar(&catalog, "catalog", ".", "directory with geosite.dat and geoip.dat")
	})
	if err != nil {
		return 2
	}
	if len(positional) > 0 {
		fmt.Fprintf(os.Stderr, "rules compile: unexpected arguments %v\n\n%s", positional, rulesUsage)
		return 2
	}
	if strings.TrimSpace(in) == "" || strings.TrimSpace(out) == "" {
		fmt.Fprintf(os.Stderr, "rules compile: --in and --out are required\n\n%s", rulesUsage)
		return 2
	}

	data, err := os.ReadFile(in)
	if err != nil {
		fmt.Fprintf(os.Stderr, "rules compile: %v\n", err)
		return 1
	}
	text := shrules.TrimBOM(string(data))
	if strings.TrimSpace(text) == "" {
		fmt.Fprintf(os.Stderr, "rules compile: %s is empty\n", in)
		return 1
	}

	siteTags, ipTags, err := shrules.RequiredTags(text)
	if err != nil {
		fmt.Fprintf(os.Stderr, "rules compile: %s: %v\n", in, err)
		return 1
	}

	dir := strings.TrimSpace(catalog)
	if dir == "" {
		dir = "."
	}
	var sites, ips []byte
	if len(siteTags) > 0 {
		sites, err = os.ReadFile(filepath.Join(dir, siteCatalogFile))
		if err != nil {
			fmt.Fprintf(os.Stderr, "rules compile: %s needs %s: %v\n", in, siteCatalogFile, err)
			fmt.Fprintf(os.Stderr, "  download it into %s (see \"shampoore-client rules --help\")\n", dir)
			return 1
		}
	}
	if len(ipTags) > 0 {
		ips, err = os.ReadFile(filepath.Join(dir, ipCatalogFile))
		if err != nil {
			fmt.Fprintf(os.Stderr, "rules compile: %s needs %s: %v\n", in, ipCatalogFile, err)
			fmt.Fprintf(os.Stderr, "  download it into %s (see \"shampoore-client rules --help\")\n", dir)
			return 1
		}
	}

	name := strings.TrimSuffix(filepath.Base(out), filepath.Ext(out))
	res, err := shrules.PruneAndCompile(shrules.CompileOptions{
		Name:          name,
		Text:          text,
		DefaultAction: shrules.DefaultActionForRole("client"),
	}, sites, ips)
	if err != nil {
		fmt.Fprintf(os.Stderr, "rules compile: %v\n", err)
		return 1
	}
	if err := writeFileAtomic(out, res.Bytes); err != nil {
		fmt.Fprintf(os.Stderr, "rules compile: %v\n", err)
		return 1
	}
	fmt.Printf("%s -> %s (%d rules, %s)\n", in, out, res.Rules, humanBytes(int64(len(res.Bytes))))
	return 0
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, storeDirMode); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".rule-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(storeFileMode); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func summarizeRuleFile(path string) (kind string, rules int, action string) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "unreadable", 0, ""
	}
	if len(data) >= 4 && string(data[:4]) == "SHRL" {
		art, artErr := shrules.ReadArtifact(bytes.NewReader(data))
		if artErr != nil {
			return "broken artifact", 0, ""
		}
		return "artifact", len(art.Rules), string(art.DefaultAction)
	}
	parsed, parseErr := shrules.Parse(shrules.TrimBOM(string(data)))
	if parseErr != nil {
		return "uncompiled text", 0, ""
	}
	return "text", len(parsed), ""
}

func describeRuleFiles(paths []string) []string {
	out := make([]string, 0, len(paths))
	for _, path := range paths {
		kind, count, action := summarizeRuleFile(path)
		line := fmt.Sprintf("%s (%s, %d rules", path, kind, count)
		if action != "" {
			line += ", default " + action
		}
		line += ")"
		out = append(out, line)
	}
	sort.Strings(out)
	return out
}
