package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/netdial"
)

const (
	subscriptionFetchTimeout = 30 * time.Second

	maxSubscriptionBody = 8 << 20
)

func runSubscriptions(args []string) int {
	if len(args) == 0 {
		printSubscriptionUsage(os.Stdout)
		return 0
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "ls", "list":
		return cmdList(rest)
	case "add":
		return cmdAdd(rest)
	case "show":
		return cmdShow(rest)
	case "update", "refresh":
		return cmdUpdate(rest)
	case "rm", "del", "delete":
		return cmdDel(rest)
	case "use":
		return cmdUse(rest)
	case "help", "-h", "--help":
		printSubscriptionUsage(os.Stdout)
		return 0
	default:
		fmt.Fprintf(os.Stderr, "unknown subscriptions command %q\n\n", cmd)
		printSubscriptionUsage(os.Stderr)
		return 2
	}
}

func printSubscriptionUsage(w io.Writer) {
	fmt.Fprint(w, `manage saved subscriptions:
  subscriptions ls [NAME] [--json]            list subscriptions and their routes
  subscriptions add <url|-|shampoore://...>   fetch a /sub URL, read stdin, or import a bundle
                    [--name NAME] [--allow-insecure-http]
  subscriptions show NAME [--json]            print the stored bundle link
  subscriptions update [NAME] [--all]         re-fetch saved URLs (NAME or everything)
  subscriptions rm NAME [--yes]               delete a subscription
  subscriptions use NAME                      make NAME the default for "run"
`)
}

func openStore() (*subscriptionStore, error) {
	path, err := storePath()
	if err != nil {
		return nil, err
	}
	return loadStore(path)
}

func splitFlags(args []string, register func(*flag.FlagSet)) ([]string, error) {
	fs := flag.NewFlagSet("", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	register(fs)
	positional := make([]string, 0, len(args))
	rest := args
	for {
		if err := fs.Parse(rest); err != nil {
			fmt.Fprintf(os.Stderr, "%v\n", err)
			return nil, err
		}
		remaining := fs.Args()
		if len(remaining) == 0 {
			break
		}
		positional = append(positional, remaining[0])
		rest = remaining[1:]
	}
	return positional, nil
}

func cmdAdd(args []string) int {
	var (
		name          string
		allowInsecure bool
	)
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.StringVar(&name, "name", "", "subscription name (defaults to the URL host)")
		fs.BoolVar(&allowInsecure, "allow-insecure-http", false, "allow plain http:// subscription URLs")
	})
	if err != nil {
		return 2
	}
	if len(positional) != 1 {
		fmt.Fprintln(os.Stderr, "usage: subscriptions add <url|-|shampoore://...> [-name NAME]")
		return 2
	}
	source := strings.TrimSpace(positional[0])

	rec, err := fetchRecord(source, name, allowInsecure)
	if err != nil {
		fmt.Fprintf(os.Stderr, "add: %v\n", err)
		return 1
	}
	st, err := openStore()
	if err != nil {
		fmt.Fprintf(os.Stderr, "add: %v\n", err)
		return 1
	}
	replaced := st.upsert(rec)
	if err := st.save(); err != nil {
		fmt.Fprintf(os.Stderr, "add: %v\n", err)
		return 1
	}
	verb := "added"
	if replaced {
		verb = "updated"
	}
	settings, _ := app.DecodeBundle(rec.Link)
	fmt.Printf("%s subscription %q (%d route(s)) -> %s\n", verb, rec.Name, len(settings), st.path)
	if len(settings) > 1 {
		fmt.Printf("pick a route with -n (see \"subscriptions ls %s\")\n", rec.Name)
	}
	return 0
}

func readSource(source string) ([]byte, error) {
	if source != "-" {
		return []byte(source), nil
	}
	data, err := io.ReadAll(io.LimitReader(os.Stdin, maxSubscriptionBody+1))
	if err != nil {
		return nil, fmt.Errorf("read stdin: %w", err)
	}
	if len(data) > maxSubscriptionBody {
		return nil, fmt.Errorf("stdin payload is too large (limit %d bytes)", maxSubscriptionBody)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil, errors.New("stdin is empty (pipe a subscription into it)")
	}
	return data, nil
}

func fetchRecord(source, name string, allowInsecure bool) (subscriptionRecord, error) {
	if source == "" {
		return subscriptionRecord{}, errors.New("empty source")
	}
	var (
		body   []byte
		stored string
	)
	switch {
	case isHTTPSource(source):
		if err := validateSubscriptionURL(source, allowInsecure); err != nil {
			return subscriptionRecord{}, err
		}
		data, err := fetchSubscription(source)
		if err != nil {
			return subscriptionRecord{}, err
		}
		body = data
		stored = source
	default:
		data, err := readSource(source)
		if err != nil {
			return subscriptionRecord{}, err
		}
		body = data
	}
	link, _, err := normalizeSubscription(body)
	if err != nil {
		return subscriptionRecord{}, err
	}
	if name = strings.TrimSpace(name); name == "" {
		name = defaultSubscriptionName(source)
	}
	return subscriptionRecord{
		Name:   name,
		Source: stored,
		Link:   link,
	}, nil
}

func normalizeSubscription(body []byte) (string, []*app.Settings, error) {
	settings, err := app.ParseSubscriptionSource(string(body))
	if err != nil {
		return "", nil, err
	}
	values := make([]app.Settings, 0, len(settings))
	for i, s := range settings {
		if s == nil {
			continue
		}
		if err := app.ValidateClientIdentity(s); err != nil {
			return "", nil, fmt.Errorf("config %d (%s): %w", i, s.Type, err)
		}
		values = append(values, *s)
	}
	if len(values) == 0 {
		return "", nil, errors.New("subscription contains no configurations")
	}
	link, err := app.EncodeBundle(values)
	if err != nil {
		return "", nil, err
	}
	return link, settings, nil
}

func isHTTPSource(src string) bool {
	lower := strings.ToLower(strings.TrimSpace(src))
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

func validateSubscriptionURL(raw string, allowInsecure bool) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("parse URL: %w", err)
	}
	if u.Scheme == "https" {
		return nil
	}
	if u.Scheme == "http" && allowInsecure {
		return nil
	}
	return fmt.Errorf("subscription URL must use https:// (pass -allow-insecure-http to override)")
}

func fetchSubscription(raw string) ([]byte, error) {
	netdial.InstallDefaultDialers()
	client := &http.Client{Timeout: subscriptionFetchTimeout}
	req, err := http.NewRequest(http.MethodGet, raw, nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Accept", "application/json, text/plain;q=0.9, */*;q=0.5")
	req.Header.Set("User-Agent", "shampoore-client")
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch subscription: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("fetch subscription: HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSubscriptionBody+1))
	if err != nil {
		return nil, fmt.Errorf("read subscription: %w", err)
	}
	if len(data) > maxSubscriptionBody {
		return nil, fmt.Errorf("subscription payload is too large (limit %d bytes)", maxSubscriptionBody)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil, errors.New("subscription payload is empty")
	}
	return data, nil
}

func defaultSubscriptionName(source string) string {
	if source == "-" {
		return "stdin"
	}
	if u, err := url.Parse(strings.TrimSpace(source)); err == nil && u.Host != "" {
		name := strings.TrimPrefix(u.Hostname(), "www.")
		if name != "" {
			return name
		}
	}
	return "bundle"
}

type subscriptionRow struct {
	Name      string `json:"name"`
	Source    string `json:"source,omitempty"`
	Default   bool   `json:"default,omitempty"`
	UpdatedAt string `json:"updated_at,omitempty"`
	Routes    []struct {
		Index  int    `json:"index"`
		Ref    string `json:"ref"`
		Name   string `json:"name,omitempty"`
		Type   string `json:"type"`
		Engine string `json:"engine,omitempty"`
		ExitID string `json:"exit_node_id,omitempty"`
	} `json:"routes"`
}

func cmdList(args []string) int {
	var asJSON bool
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.BoolVar(&asJSON, "json", false, "print JSON")
	})
	if err != nil {
		return 2
	}
	st, err := openStore()
	if err != nil {
		fmt.Fprintf(os.Stderr, "ls: %v\n", err)
		return 1
	}
	records := st.list()
	if len(records) == 0 {
		fmt.Fprintf(os.Stderr, "ls: %v\n", errNoSubscriptions)
		return 1
	}
	filter := ""
	if len(positional) > 0 {
		filter = strings.TrimSpace(positional[0])
	}

	if asJSON {
		rows := make([]subscriptionRow, 0, len(records))
		for _, rec := range records {
			if filter != "" && rec.Name != filter {
				continue
			}
			rows = append(rows, buildSubscriptionRow(st, rec))
		}
		if len(rows) == 0 {
			fmt.Fprintf(os.Stderr, "ls: subscription %q not found\n", filter)
			return 1
		}
		data, err := json.MarshalIndent(rows, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "ls: %v\n", err)
			return 1
		}
		fmt.Println(string(data))
		return 0
	}

	found := false
	for _, rec := range records {
		if filter != "" && rec.Name != filter {
			continue
		}
		found = true
		printSubscription(st, rec)
	}
	if !found {
		fmt.Fprintf(os.Stderr, "ls: subscription %q not found\n", filter)
		return 1
	}
	return 0
}

func buildSubscriptionRow(st *subscriptionStore, rec subscriptionRecord) subscriptionRow {
	row := subscriptionRow{
		Name:      rec.Name,
		Source:    rec.Source,
		Default:   st.file.Default == rec.Name,
		UpdatedAt: rec.UpdatedAt.Local().Format(time.RFC3339),
	}
	entries, err := routesOf(rec)
	if err != nil {
		return row
	}
	for _, e := range entries {
		row.Routes = append(row.Routes, struct {
			Index  int    `json:"index"`
			Ref    string `json:"ref"`
			Name   string `json:"name,omitempty"`
			Type   string `json:"type"`
			Engine string `json:"engine,omitempty"`
			ExitID string `json:"exit_node_id,omitempty"`
		}{
			Index:  e.Ref.Index,
			Ref:    e.Ref.String(),
			Name:   e.Name,
			Type:   e.Type,
			Engine: e.Engine,
			ExitID: e.ExitID,
		})
	}
	return row
}

func printSubscription(st *subscriptionStore, rec subscriptionRecord) {
	source := rec.Source
	if source == "" {
		source = "offline"
	}
	marker := " "
	if st.file.Default == rec.Name {
		marker = "*"
	}
	updated := rec.UpdatedAt.Local().Format("2006-01-02 15:04")
	fmt.Printf("%s %s  (%s, updated %s)\n", marker, rec.Name, source, updated)
	entries, err := routesOf(rec)
	if err != nil {
		fmt.Printf("  ! cannot decode bundle: %v\n", err)
		return
	}
	for _, e := range entries {
		printRouteLineFor(e)
	}
}

func printRouteLineFor(e routeEntry) {
	engine := ""
	if e.Engine != "" {
		engine = " engine=" + e.Engine
	}
	exit := ""
	if e.ExitID != "" {
		exit = " exit=" + e.ExitID
	}
	fmt.Printf("  %d. %-22s %s%s%s\n", e.Ref.Index, e.label(), e.Type, engine, exit)
}

func cmdShow(args []string) int {
	var (
		asJSON bool
		index  int
	)
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.BoolVar(&asJSON, "json", false, "print JSON")
		fs.IntVar(&index, "n", 0, "print only route N of the subscription")
	})
	if err != nil {
		return 2
	}
	if len(positional) != 1 {
		fmt.Fprintln(os.Stderr, "usage: subscriptions show NAME [--json] [-n INDEX]")
		return 2
	}
	st, err := openStore()
	if err != nil {
		fmt.Fprintf(os.Stderr, "show: %v\n", err)
		return 1
	}
	name := strings.TrimSpace(positional[0])
	rec, ok := st.find(name)
	if !ok {
		fmt.Fprintf(os.Stderr, "show: subscription %q not found (have: %s)\n",
			name, strings.Join(recordNames(st.list()), ", "))
		return 1
	}
	link := rec.Link
	if index > 0 {
		settings, err := resolveRouteRef(st, routeRef{Subscription: name, Index: index})
		if err != nil {
			fmt.Fprintf(os.Stderr, "show: %v\n", err)
			return 1
		}
		link, err = app.EncodeBundleLink(settings)
		if err != nil {
			fmt.Fprintf(os.Stderr, "show: %v\n", err)
			return 1
		}
	}
	if asJSON {
		payload := map[string]any{
			"name": rec.Name,
			"link": link,
		}
		if rec.Source != "" {
			payload["source"] = rec.Source
		}
		data, err := json.MarshalIndent(payload, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "show: %v\n", err)
			return 1
		}
		fmt.Println(string(data))
		return 0
	}
	fmt.Println(link)
	return 0
}

func cmdUse(args []string) int {
	positional, err := splitFlags(args, func(*flag.FlagSet) {})
	if err != nil {
		return 2
	}
	if len(positional) != 1 {
		fmt.Fprintln(os.Stderr, "usage: subscriptions use NAME")
		return 2
	}
	name := strings.TrimSpace(positional[0])
	st, err := openStore()
	if err != nil {
		fmt.Fprintf(os.Stderr, "use: %v\n", err)
		return 1
	}
	if !st.setDefault(name) {
		fmt.Fprintf(os.Stderr, "use: subscription %q not found (have: %s)\n",
			name, strings.Join(recordNames(st.list()), ", "))
		return 1
	}
	if err := st.save(); err != nil {
		fmt.Fprintf(os.Stderr, "use: %v\n", err)
		return 1
	}
	fmt.Printf("default subscription: %s\n", name)
	return 0
}

func cmdUpdate(args []string) int {
	var all bool
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.BoolVar(&all, "all", false, "update every saved subscription")
	})
	if err != nil {
		return 2
	}
	st, err := openStore()
	if err != nil {
		fmt.Fprintf(os.Stderr, "update: %v\n", err)
		return 1
	}
	records := st.list()
	if len(records) == 0 {
		fmt.Fprintf(os.Stderr, "update: %v\n", errNoSubscriptions)
		return 1
	}
	target := ""
	if len(positional) > 0 {
		target = strings.TrimSpace(positional[0])
	}

	if target == "" && !all {
		if rec, ok := st.defaultRecord(); ok {
			target = rec.Name
		} else if len(records) == 1 {
			target = records[0].Name
		} else {
			fmt.Fprintln(os.Stderr, "update: several subscriptions saved; pass NAME or --all")
			return 2
		}
	}
	updated, skipped, failed := 0, 0, 0
	for _, rec := range records {
		if target != "" && rec.Name != target {
			continue
		}
		if rec.Source == "" {
			fmt.Printf("%s: no source URL (offline bundle), skipped\n", rec.Name)
			skipped++
			continue
		}
		fresh, err := fetchRecord(rec.Source, rec.Name, true)
		if err != nil {

			fmt.Fprintf(os.Stderr, "%s: update failed, keeping the saved bundle: %v\n", rec.Name, err)
			failed++
			continue
		}
		st.upsert(fresh)
		fmt.Printf("%s: updated\n", rec.Name)
		updated++
	}
	if target != "" && updated == 0 && skipped == 0 && failed == 0 {
		fmt.Fprintf(os.Stderr, "update: subscription %q not found\n", target)
		return 1
	}
	if updated > 0 {
		if err := st.save(); err != nil {
			fmt.Fprintf(os.Stderr, "update: %v\n", err)
			return 1
		}
	}
	if failed > 0 {
		return 1
	}
	fmt.Printf("updated %d subscription(s), skipped %d\n", updated, skipped)
	return 0
}

func cmdDel(args []string) int {
	var assumeYes bool
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.BoolVar(&assumeYes, "yes", false, "delete without asking")
		fs.BoolVar(&assumeYes, "y", false, "delete without asking")
	})
	if err != nil {
		return 2
	}
	if len(positional) != 1 {
		fmt.Fprintln(os.Stderr, "usage: subscriptions rm NAME [--yes]")
		return 2
	}
	name := strings.TrimSpace(positional[0])
	st, err := openStore()
	if err != nil {
		fmt.Fprintf(os.Stderr, "rm: %v\n", err)
		return 1
	}
	if _, ok := st.find(name); !ok {
		fmt.Fprintf(os.Stderr, "rm: subscription %q not found (have: %s)\n",
			name, strings.Join(recordNames(st.list()), ", "))
		return 1
	}
	if !assumeYes && stdinIsTerminal() {
		fmt.Printf("delete subscription %q? [y/N] ", name)
		if !confirmStdin() {
			fmt.Println("cancelled")
			return 1
		}
	}
	if !st.remove(name) {
		return 1
	}
	if err := st.save(); err != nil {
		fmt.Fprintf(os.Stderr, "rm: %v\n", err)
		return 1
	}
	fmt.Printf("deleted subscription %q\n", name)
	return 0
}

func recordNames(records []subscriptionRecord) []string {
	out := make([]string, 0, len(records))
	for _, rec := range records {
		out = append(out, rec.Name)
	}
	sort.Strings(out)
	return out
}
