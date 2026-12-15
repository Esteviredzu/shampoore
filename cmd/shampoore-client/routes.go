package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
)

type routeRef struct {
	Subscription string
	Index        int
}

func (r routeRef) String() string {
	return fmt.Sprintf("%s#%d", r.Subscription, r.Index)
}

func parseRouteRef(raw string) (routeRef, bool) {
	raw = strings.TrimSpace(raw)
	i := strings.LastIndexByte(raw, '#')
	if i <= 0 || i == len(raw)-1 {
		return routeRef{}, false
	}
	name := strings.TrimSpace(raw[:i])
	n, err := strconv.Atoi(strings.TrimSpace(raw[i+1:]))
	if err != nil || n < 0 || name == "" {
		return routeRef{}, false
	}
	return routeRef{Subscription: name, Index: n}, true
}

type routeEntry struct {
	Ref      routeRef
	Name     string
	Type     string
	Engine   string
	ExitID   string
	UserID   string
	Settings *app.Settings
}

func (e routeEntry) label() string {
	if strings.TrimSpace(e.Name) != "" {
		return e.Name
	}
	if e.Type != "" {
		return e.Type
	}
	return "route"
}

func routesOf(rec subscriptionRecord) ([]routeEntry, error) {
	settings, err := app.ParseSubscriptionSource(rec.Link)
	if err != nil {
		return nil, fmt.Errorf("subscription %q: %w", rec.Name, err)
	}
	out := make([]routeEntry, 0, len(settings))
	for i, s := range settings {
		if s == nil {
			continue
		}
		out = append(out, routeEntry{
			Ref:      routeRef{Subscription: rec.Name, Index: i + 1},
			Name:     strings.TrimSpace(s.Name),
			Type:     strings.TrimSpace(s.Type),
			Engine:   app.EngineName(app.DescriptorEngine(s.Type)),
			ExitID:   strings.TrimSpace(s.ExitNodeID),
			UserID:   strings.TrimSpace(s.UserID),
			Settings: s,
		})
	}
	return out, nil
}

func allRoutes(st *subscriptionStore) ([]routeEntry, error) {
	var out []routeEntry
	for _, rec := range st.list() {
		entries, err := routesOf(rec)
		if err != nil {
			return nil, err
		}
		out = append(out, entries...)
	}
	return out, nil
}

func cmdRoutes(args []string) int {
	var asJSON bool
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.BoolVar(&asJSON, "json", false, "print JSON")
	})
	if err != nil {
		return 2
	}
	st, err := openStore()
	if err != nil {
		fmt.Fprintf(os.Stderr, "routes: %v\n", err)
		return 1
	}
	entries, err := allRoutes(st)
	if err != nil {
		fmt.Fprintf(os.Stderr, "routes: %v\n", err)
		return 1
	}
	if filter := strings.Join(positional, " "); strings.TrimSpace(filter) != "" {
		name := strings.TrimSpace(filter)
		kept := entries[:0]
		for _, e := range entries {
			if e.Ref.Subscription == name {
				kept = append(kept, e)
			}
		}
		entries = kept
	}
	if asJSON {
		return writeJSONList(entries)
	}
	if len(entries) == 0 {
		fmt.Fprintln(os.Stderr, errNoSubscriptions)
		return 1
	}
	for _, e := range entries {
		printRouteLine(e)
	}
	return 0
}

func printRouteLine(e routeEntry) {
	engine := ""
	if e.Engine != "" {
		engine = " engine=" + e.Engine
	}
	exit := ""
	if e.ExitID != "" {
		exit = " exit=" + e.ExitID
	}
	fmt.Printf("%-24s %-22s %s%s%s\n", e.Ref.String(), e.label(), e.Type, engine, exit)
}

func writeJSONList(entries []routeEntry) int {
	type row struct {
		Ref    string `json:"ref"`
		Name   string `json:"name,omitempty"`
		Type   string `json:"type"`
		Engine string `json:"engine,omitempty"`
		ExitID string `json:"exit_node_id,omitempty"`
		UserID string `json:"user_id,omitempty"`
	}
	rows := make([]row, 0, len(entries))
	for _, e := range entries {
		rows = append(rows, row{
			Ref:    e.Ref.String(),
			Name:   e.Name,
			Type:   e.Type,
			Engine: e.Engine,
			ExitID: e.ExitID,
			UserID: e.UserID,
		})
	}
	data, err := json.MarshalIndent(rows, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "json: %v\n", err)
		return 1
	}
	fmt.Println(string(data))
	return 0
}

func cmdBundle(args []string) int {
	positional, err := splitFlags(args, func(*flag.FlagSet) {})
	if err != nil {
		return 2
	}
	if len(positional) == 0 {
		fmt.Fprintln(os.Stderr, "usage: shampoore-client bundle SUB#IDX [SUB#IDX...]")
		return 2
	}
	st, err := openStore()
	if err != nil {
		fmt.Fprintf(os.Stderr, "bundle: %v\n", err)
		return 1
	}
	chosen := make([]app.Settings, 0, len(positional))
	for _, raw := range positional {
		ref, ok := parseRouteRef(raw)
		if !ok {
			fmt.Fprintf(os.Stderr, "bundle: %q is not SUB#IDX\n", raw)
			return 2
		}
		settings, err := resolveRouteRef(st, ref)
		if err != nil {
			fmt.Fprintf(os.Stderr, "bundle: %v\n", err)
			return 1
		}
		chosen = append(chosen, *settings)
	}
	link, err := app.EncodeBundle(chosen)
	if err != nil {
		fmt.Fprintf(os.Stderr, "bundle: %v\n", err)
		return 1
	}
	fmt.Println(link)
	return 0
}

func resolveRouteRef(st *subscriptionStore, ref routeRef) (*app.Settings, error) {
	rec, ok := st.find(ref.Subscription)
	if !ok {
		fmt.Fprintf(os.Stderr, "have: %s\n", strings.Join(recordNames(st.list()), ", "))
		return nil, fmt.Errorf("subscription %q not found", ref.Subscription)
	}
	entries, err := routesOf(rec)
	if err != nil {
		return nil, err
	}
	index := ref.Index
	if index == 0 {
		if len(entries) != 1 {
			return nil, fmt.Errorf("subscription %q has %d routes; pick one as %s#N",
				rec.Name, len(entries), rec.Name)
		}
		index = 1
	}
	if index > len(entries) {
		return nil, fmt.Errorf("route %s#%d is out of range: subscription %q has %d route(s)",
			rec.Name, index, rec.Name, len(entries))
	}
	return entries[index-1].Settings, nil
}

var _ = io.Discard
