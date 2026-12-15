package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
)

func seedStore(t *testing.T, name string) *subscriptionStore {
	t.Helper()
	withStore(t)
	link, err := normalizeRawSubscriptionJSON(testSubscriptionJSON)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	st, err := openStore()
	if err != nil {
		t.Fatal(err)
	}
	st.upsert(subscriptionRecord{Name: name, Link: link})
	if err := st.save(); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestParseRouteRef(t *testing.T) {
	ref, ok := parseRouteRef("work#2")
	if !ok || ref.Subscription != "work" || ref.Index != 2 {
		t.Fatalf("parseRouteRef = %+v/%v", ref, ok)
	}
	for _, raw := range []string{"work", "#2", "work#", "work#x", "#", ""} {
		if _, ok := parseRouteRef(raw); ok {
			t.Fatalf("parseRouteRef(%q) accepted an invalid reference", raw)
		}
	}
	if got := ref.String(); got != "work#2" {
		t.Fatalf("routeRef.String() = %q", got)
	}
}

func TestRoutesOfDecodesEveryRoute(t *testing.T) {
	link, err := normalizeRawSubscriptionJSON(testSubscriptionJSON)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := routesOf(subscriptionRecord{Name: "sub", Link: link})
	if err != nil {
		t.Fatalf("routesOf: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("routes = %d, want 2", len(entries))
	}
	if entries[0].Ref.Index != 1 || entries[1].Ref.Index != 2 {
		t.Fatalf("indexes = %d/%d", entries[0].Ref.Index, entries[1].Ref.Index)
	}
	if entries[0].Type != "raw_ws" || entries[1].Type != "silo" {
		t.Fatalf("types = %q/%q", entries[0].Type, entries[1].Type)
	}
	if entries[0].Engine == "" {
		t.Fatal("engine was not resolved from the descriptor")
	}
	if entries[0].Ref.String() != "sub#1" {
		t.Fatalf("ref = %q", entries[0].Ref.String())
	}
}

func TestRoutesOfRejectsBrokenBundle(t *testing.T) {
	if _, err := routesOf(subscriptionRecord{Name: "bad", Link: "shampoore://AAA"}); err == nil {
		t.Fatal("a broken bundle decoded into routes")
	}
}

func TestResolveRouteRefSingleRouteWithoutIndex(t *testing.T) {
	st := seedStore(t, "one")

	if _, err := resolveRouteRef(st, routeRef{Subscription: "one"}); err == nil {
		t.Fatal("a multi-route subscription resolved without an index")
	}
	settings, err := resolveRouteRef(st, routeRef{Subscription: "one", Index: 1})
	if err != nil {
		t.Fatalf("resolveRouteRef: %v", err)
	}
	if settings.Type != "raw_ws" {
		t.Fatalf("type = %q", settings.Type)
	}
}

func TestResolveRouteRefSingleRouteSubscription(t *testing.T) {
	withStore(t)
	link, err := normalizeRawSubscriptionJSON(`[{"name":"solo","type":"raw_ws","user_id":"alice",
		"exit_node_id":"2","encryption_password":"k",
		"transport":{"server_url":"wss://example.test","room":"r","password":"p"}}]`)
	if err != nil {
		t.Fatal(err)
	}
	st, err := openStore()
	if err != nil {
		t.Fatal(err)
	}
	st.upsert(subscriptionRecord{Name: "solo", Link: link})
	settings, err := resolveRouteRef(st, routeRef{Subscription: "solo"})
	if err != nil {
		t.Fatalf("resolveRouteRef without an index: %v", err)
	}
	if settings.Type != "raw_ws" {
		t.Fatalf("type = %q", settings.Type)
	}
}

func TestCmdBundleComposesChosenRoutes(t *testing.T) {
	seedStore(t, "work")
	out := captureStdout(t, func() {
		if code := cmdBundle([]string{"work#1", "work#2"}); code != 0 {
			t.Fatalf("cmdBundle = %d", code)
		}
	})
	link := strings.TrimSpace(out)
	if !app.IsBundle(link) {
		t.Fatalf("bundle = %q", link)
	}
	settings, err := app.DecodeBundle(link)
	if err != nil {
		t.Fatalf("decode bundle: %v", err)
	}
	if len(settings) != 2 {
		t.Fatalf("configs = %d, want 2", len(settings))
	}
	if settings[0].Type != "raw_ws" || settings[1].Type != "silo" {
		t.Fatalf("types = %q/%q", settings[0].Type, settings[1].Type)
	}
}

func TestCmdBundleRejectsBadReferences(t *testing.T) {
	seedStore(t, "work")
	if code := cmdBundle([]string{"work"}); code != 2 {
		t.Fatalf("cmdBundle without #IDX = %d, want 2", code)
	}
	if code := cmdBundle([]string{"work#9"}); code != 1 {
		t.Fatalf("cmdBundle with an out-of-range index = %d, want 1", code)
	}
	if code := cmdBundle(nil); code != 2 {
		t.Fatalf("cmdBundle without arguments = %d, want 2", code)
	}
}

func TestRoutesJSONShape(t *testing.T) {
	seedStore(t, "work")
	out := captureStdout(t, func() {
		if code := cmdRoutes([]string{"--json"}); code != 0 {
			t.Fatalf("cmdRoutes = %d", code)
		}
	})
	var rows []map[string]any
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		t.Fatalf("routes --json is not JSON: %v (%s)", err, out)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	for _, key := range []string{"ref", "type"} {
		if _, ok := rows[0][key]; !ok {
			t.Fatalf("row is missing %q: %v", key, rows[0])
		}
	}
}

func TestStatusReportsConfiguration(t *testing.T) {
	seedStore(t, "work")
	out := captureStdout(t, func() {
		if code := cmdStatus([]string{}); code != 0 {
			t.Fatalf("cmdStatus = %d", code)
		}
	})
	for _, want := range []string{"subscriptions: work", "routes:", "work#1", "work#2"} {
		if !strings.Contains(out, want) {
			t.Fatalf("status output is missing %q:\n%s", want, out)
		}
	}
}

func TestStatusJSONShape(t *testing.T) {
	seedStore(t, "work")
	out := captureStdout(t, func() {
		if code := cmdStatus([]string{"--json"}); code != 0 {
			t.Fatalf("cmdStatus --json = %d", code)
		}
	})
	var report map[string]any
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("status --json is not JSON: %v (%s)", err, out)
	}
	for _, key := range []string{"subscriptions", "routes"} {
		if _, ok := report[key]; !ok {
			t.Fatalf("report is missing %q: %v", key, report)
		}
	}
}

func TestDoctorJSONShape(t *testing.T) {
	t.Setenv(configDirEnv, t.TempDir())
	out := captureStdout(t, func() {

		_ = cmdDoctor([]string{"--json"})
	})
	var checks []doctorCheck
	if err := json.Unmarshal([]byte(out), &checks); err != nil {
		t.Fatalf("doctor --json is not JSON: %v (%s)", err, out)
	}
	if len(checks) == 0 {
		t.Fatal("doctor returned no checks")
	}
	seen := map[string]bool{}
	for _, c := range checks {
		if c.Name == "" {
			t.Fatalf("a check has no name: %+v", c)
		}
		seen[c.Name] = true
	}
	for _, want := range []string{"config dir", "subscriptions file", "catalogs", "transports"} {
		if !seen[want] {
			t.Fatalf("doctor is missing the %q check (have %v)", want, seen)
		}
	}
}

func TestDoctorDetectsBrokenStore(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "subscriptions.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(configDirEnv, dir)

	failed := false
	for _, check := range runDoctor() {
		if check.Name == "subscriptions file" && !check.OK {
			failed = true
			if check.Hint == "" {
				t.Fatal("the failing check has no hint")
			}
		}
	}
	if !failed {
		t.Fatal("doctor did not flag an unparsable subscriptions file")
	}
}

func TestTransportsList(t *testing.T) {
	out := captureStdout(t, func() {
		if code := cmdTransports([]string{"--json"}); code != 0 {
			t.Fatalf("cmdTransports = %d", code)
		}
	})
	var rows []transportsRow
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		t.Fatalf("transports --json is not JSON: %v", err)
	}
	if len(rows) == 0 {
		t.Fatal("no transports were registered")
	}
	kinds := map[string]bool{}
	for _, row := range rows {
		kinds[row.Kind] = true
		if row.DisplayName == "" {
			t.Fatalf("%s has no display name", row.Kind)
		}
		for _, field := range row.Fields {
			if field == "multiuser" || field == "encryption_password" {
				t.Fatalf("%s exposes the internal field %q", row.Kind, field)
			}
		}
	}
	if !kinds["raw_ws"] {
		t.Fatalf("raw_ws is missing from the list: %v", kinds)
	}
}

func TestTransportsUnknownFilter(t *testing.T) {
	if code := cmdTransports([]string{"no-such-transport"}); code != 1 {
		t.Fatalf("cmdTransports with an unknown kind = %d, want 1", code)
	}
}

func TestShowPrintsBundleAndJSON(t *testing.T) {
	seedStore(t, "work")
	link := strings.TrimSpace(captureStdout(t, func() {
		if code := cmdShow([]string{"work"}); code != 0 {
			t.Fatalf("cmdShow = %d", code)
		}
	}))
	if !app.IsBundle(link) {
		t.Fatalf("show printed %q", link)
	}

	out := captureStdout(t, func() {
		if code := cmdShow([]string{"work", "--json"}); code != 0 {
			t.Fatalf("cmdShow --json = %d", code)
		}
	})
	var payload map[string]any
	if err := json.Unmarshal([]byte(out), &payload); err != nil {
		t.Fatalf("show --json is not JSON: %v", err)
	}
	if payload["name"] != "work" || payload["link"] == "" {
		t.Fatalf("payload = %v", payload)
	}

	single := strings.TrimSpace(captureStdout(t, func() {
		if code := cmdShow([]string{"work", "-n", "2"}); code != 0 {
			t.Fatalf("cmdShow -n = %d", code)
		}
	}))
	settings, err := app.DecodeBundle(single)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(settings) != 1 || settings[0].Type != "silo" {
		t.Fatalf("narrowed bundle = %+v", settings)
	}
}

func TestAddFromStdin(t *testing.T) {
	withStore(t)

	restore := replaceStdin(t, testSubscriptionJSON)
	defer restore()
	rec, err := fetchRecord("-", "piped", false)
	if err != nil {
		t.Fatalf("fetchRecord from stdin: %v", err)
	}
	if rec.Name != "piped" || rec.Source != "" {
		t.Fatalf("record = %+v, want name=piped and no source", rec)
	}
	if !app.IsBundle(rec.Link) {
		t.Fatalf("stored link = %q", rec.Link)
	}
}

func TestUseAndDefaultSelection(t *testing.T) {
	st := seedStore(t, "work")

	link, err := normalizeRawSubscriptionJSON(`[{"name":"solo","type":"raw_ws","user_id":"a",
		"exit_node_id":"1","encryption_password":"k",
		"transport":{"server_url":"wss://e.test","room":"r","password":"p"}}]`)
	if err != nil {
		t.Fatal(err)
	}
	st.upsert(subscriptionRecord{Name: "other", Link: link})
	if err := st.save(); err != nil {
		t.Fatal(err)
	}

	if _, err := pickSubscription(st, ""); err == nil {
		t.Fatal("picked a subscription without a default")
	}
	if code := cmdUse([]string{"other"}); code != 0 {
		t.Fatalf("cmdUse = %d", code)
	}

	st, err = openStore()
	if err != nil {
		t.Fatal(err)
	}
	name, err := pickSubscription(st, "")
	if err != nil || name != "other" {
		t.Fatalf("pickSubscription = %q/%v", name, err)
	}

	if code := cmdDel([]string{"other", "--yes"}); code != 0 {
		t.Fatalf("cmdDel = %d", code)
	}
	reloaded, err := openStore()
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.file.Default != "" {
		t.Fatalf("default = %q after deleting the default subscription", reloaded.file.Default)
	}
	if name, err := pickSubscription(reloaded, ""); err != nil || name != "work" {
		t.Fatalf("pickSubscription after delete = %q/%v", name, err)
	}
}
