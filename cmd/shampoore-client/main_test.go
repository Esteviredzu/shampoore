package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
)

const testSubscriptionJSON = `[
  {
    "name": "raw-relay",
    "type": "raw_ws",
    "user_id": "alice",
    "exit_node_id": "2",
    "encryption_password": "alice-key",
    "transport": {"server_url": "wss://ws.example.com", "room": "tunnel-1", "password": "room-pass"}
  },
  {
    "name": "silo-relay",
    "type": "silo",
    "user_id": "alice",
    "exit_node_id": "2",
    "encryption_password": "alice-key",
    "transport": {"endpoint": "s3.example.com", "bucket": "b", "access_key": "a", "secret_key": "s"}
  }
]`

func withStore(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "subscriptions.json")
	t.Setenv("SHAMPOORE_SUBSCRIPTIONS", path)
	return path
}

func TestStoreSaveLoadAndAtomicWrite(t *testing.T) {
	path := withStore(t)
	st, err := loadStore(path)
	if err != nil {
		t.Fatalf("loadStore: %v", err)
	}
	if st.upsert(subscriptionRecord{Name: "b", Link: "shampoore://bbb"}) {
		t.Fatal("upsert reported a replacement for a new record")
	}
	if st.upsert(subscriptionRecord{Name: "a", Link: "shampoore://aaa"}) {
		t.Fatal("upsert reported a replacement for a new record")
	}
	if err := st.save(); err != nil {
		t.Fatalf("save: %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if perm := info.Mode().Perm(); perm != storeFileMode {
		t.Fatalf("subscriptions.json mode = %o, want %o", perm, storeFileMode)
	}
	if matches, _ := filepath.Glob(filepath.Join(filepath.Dir(path), ".subscriptions-*")); len(matches) != 0 {
		t.Fatalf("temp files left behind: %v", matches)
	}

	reloaded, err := loadStore(path)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	records := reloaded.list()
	if len(records) != 2 || records[0].Name != "a" || records[1].Name != "b" {
		t.Fatalf("records = %+v, want sorted a,b", records)
	}
	if !reloaded.upsert(subscriptionRecord{Name: "a", Link: "shampoore://new"}) {
		t.Fatal("upsert did not report a replacement")
	}
	if rec, _ := reloaded.find("a"); rec.Link != "shampoore://new" {
		t.Fatalf("replaced link = %q", rec.Link)
	}
}

func TestStoreRejectsUnparsableFile(t *testing.T) {
	path := withStore(t)
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadStore(path); err == nil {
		t.Fatal("an unparsable store was accepted")
	}
}

func TestStoreRemoveAndDeduplicate(t *testing.T) {
	path := withStore(t)
	st, err := loadStore(path)
	if err != nil {
		t.Fatal(err)
	}
	st.file.Subscriptions = []subscriptionRecord{
		{Name: "keep", Link: "shampoore://k"},
		{Name: "keep", Link: "shampoore://dup"},
		{Name: "", Link: "shampoore://nameless"},
	}
	if err := st.save(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := loadStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(reloaded.list()); got != 1 {
		t.Fatalf("records after sanitize = %d, want 1", got)
	}
	if !reloaded.remove("keep") {
		t.Fatal("remove failed")
	}
	if reloaded.remove("keep") {
		t.Fatal("remove of a missing record reported success")
	}
}

func TestCmdAddFromServerAndList(t *testing.T) {
	withStore(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/sub/token" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(testSubscriptionJSON))
	}))
	defer srv.Close()

	if code := cmdAdd([]string{"-allow-insecure-http", srv.URL + "/sub/token"}); code != 0 {
		t.Fatalf("cmdAdd = %d", code)
	}

	st, err := openStore()
	if err != nil {
		t.Fatal(err)
	}
	records := st.list()
	if len(records) != 1 {
		t.Fatalf("records = %+v", records)
	}
	rec := records[0]
	if rec.Source != srv.URL+"/sub/token" {
		t.Fatalf("source = %q", rec.Source)
	}
	if !app.IsBundle(rec.Link) {
		t.Fatalf("stored link is not a bundle: %q", rec.Link)
	}
	settings, err := app.DecodeBundle(rec.Link)
	if err != nil {
		t.Fatalf("decode stored bundle: %v", err)
	}
	if len(settings) != 2 {
		t.Fatalf("stored configs = %d, want 2", len(settings))
	}

	if code := cmdList(nil); code != 0 {
		t.Fatalf("cmdList = %d", code)
	}
}

func TestCmdAddRejectsPlainHTTPByDefault(t *testing.T) {
	withStore(t)
	if code := cmdAdd([]string{"http://example.test/sub"}); code != 1 {
		t.Fatalf("cmdAdd over plain http = %d, want 1", code)
	}
}

func TestCmdAddImportsOfflineBundle(t *testing.T) {
	withStore(t)
	link, err := normalizeRawSubscriptionJSON(testSubscriptionJSON)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if code := cmdAdd([]string{"-name", "offline", link}); code != 0 {
		t.Fatalf("cmdAdd(bundle) = %d", code)
	}
	st, err := openStore()
	if err != nil {
		t.Fatal(err)
	}
	rec, ok := st.find("offline")
	if !ok {
		t.Fatal("offline subscription was not saved")
	}
	if rec.Source != "" {
		t.Fatalf("offline subscription source = %q, want empty", rec.Source)
	}
}

func TestCmdUpdateKeepsTheOldBundleOnFailure(t *testing.T) {
	withStore(t)
	var fail bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(testSubscriptionJSON))
	}))
	defer srv.Close()

	if code := cmdAdd([]string{"-allow-insecure-http", "-name", "sub", srv.URL}); code != 0 {
		t.Fatalf("cmdAdd = %d", code)
	}
	st, err := openStore()
	if err != nil {
		t.Fatal(err)
	}
	before, _ := st.find("sub")

	fail = true
	if code := cmdUpdate([]string{"sub"}); code != 1 {
		t.Fatalf("cmdUpdate with a failing server = %d, want 1", code)
	}
	st, err = openStore()
	if err != nil {
		t.Fatal(err)
	}
	after, _ := st.find("sub")
	if after.Link != before.Link {
		t.Fatal("a failed update overwrote the working bundle")
	}

	fail = false
	if code := cmdUpdate([]string{"sub"}); code != 0 {
		t.Fatalf("cmdUpdate = %d", code)
	}
}

func TestCmdUpdateSkipsOfflineSubscriptions(t *testing.T) {
	withStore(t)
	link, err := normalizeRawSubscriptionJSON(testSubscriptionJSON)
	if err != nil {
		t.Fatal(err)
	}
	if code := cmdAdd([]string{"-name", "offline", link}); code != 0 {
		t.Fatalf("cmdAdd = %d", code)
	}
	if code := cmdUpdate(nil); code != 0 {
		t.Fatalf("cmdUpdate = %d, want 0 (offline records are skipped)", code)
	}
}

func TestCmdDel(t *testing.T) {
	withStore(t)
	link, err := normalizeRawSubscriptionJSON(testSubscriptionJSON)
	if err != nil {
		t.Fatal(err)
	}
	if code := cmdAdd([]string{"-name", "gone", link}); code != 0 {
		t.Fatalf("cmdAdd = %d", code)
	}
	if code := cmdDel([]string{"gone"}); code != 0 {
		t.Fatalf("cmdDel = %d", code)
	}
	st, err := openStore()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := st.find("gone"); ok {
		t.Fatal("subscription was not deleted")
	}
	if code := cmdDel([]string{"gone"}); code != 1 {
		t.Fatalf("cmdDel of a missing subscription = %d, want 1", code)
	}
}

func TestResolveRouteRequiresExplicitSelection(t *testing.T) {
	withStore(t)
	link, err := normalizeRawSubscriptionJSON(testSubscriptionJSON)
	if err != nil {
		t.Fatal(err)
	}
	st, err := openStore()
	if err != nil {
		t.Fatal(err)
	}
	st.upsert(subscriptionRecord{Name: "one", Link: link})
	if err := st.save(); err != nil {
		t.Fatal(err)
	}

	if code := runConnect([]string{}); code != 1 {
		t.Fatalf("runConnect without -n on a multi-route subscription = %d, want 1", code)
	}
	if _, err := resolveRouteRef(st, routeRef{Subscription: "one", Index: 3}); err == nil {
		t.Fatal("accepted an out-of-range route")
	}
	settings, err := resolveRouteRef(st, routeRef{Subscription: "one", Index: 2})
	if err != nil {
		t.Fatalf("resolveRouteRef: %v", err)
	}
	if settings.Type != "silo" {
		t.Fatalf("resolved route %q", settings.Type)
	}

	st.upsert(subscriptionRecord{Name: "two", Link: link})
	if err := st.save(); err != nil {
		t.Fatal(err)
	}
	if code := runConnect([]string{"-n", "1"}); code != 1 {
		t.Fatalf("runConnect with ambiguous subscriptions = %d, want 1", code)
	}

	if code := cmdUse([]string{"two"}); code != 0 {
		t.Fatalf("cmdUse = %d", code)
	}
	if _, label, err := loadRunSettings(&runOptions{routeIndex: 1}); err != nil || label != "two" {
		t.Fatalf("loadRunSettings with a default = %q/%v, want label \"two\"", label, err)
	}
	if _, err := pickSubscription(st, "nope"); err == nil {
		t.Fatal("accepted an unknown subscription name")
	}
}

func TestDispatchRoutesCommands(t *testing.T) {
	withStore(t)
	if code := dispatch(nil); code != 0 {

		t.Fatalf("dispatch() with no subscriptions = %d, want 0", code)
	}
	if code := dispatch([]string{"help"}); code != 0 {
		t.Fatalf("dispatch(help) = %d", code)
	}
	if code := dispatch([]string{"version"}); code != 0 {
		t.Fatalf("dispatch(version) = %d", code)
	}
	if code := dispatch([]string{"nonsense"}); code != 2 {
		t.Fatalf("dispatch(nonsense) = %d", code)
	}
	if code := dispatch([]string{"ls"}); code != 1 {
		t.Fatalf("dispatch(ls) without subscriptions = %d, want 1", code)
	}
}

func TestRunRejectsRoutesWithoutSubscriptions(t *testing.T) {
	withStore(t)
	if code := runConnect([]string{"-n", "1"}); code != 1 {
		t.Fatalf("runConnect without subscriptions = %d, want 1", code)
	}
	if code := runConnect([]string{"--mode", "bogus"}); code != 2 {
		t.Fatalf("runConnect with a bad mode = %d, want 2", code)
	}
}

func TestParseRouteIndex(t *testing.T) {
	if n, err := parseRouteIndex(" 3 "); err != nil || n != 3 {
		t.Fatalf("parseRouteIndex = %d/%v", n, err)
	}
	for _, raw := range []string{"0", "-1", "abc", ""} {
		if _, err := parseRouteIndex(raw); err == nil {
			t.Fatalf("parseRouteIndex(%q) accepted an invalid value", raw)
		}
	}
}

func TestRecordNamesSorted(t *testing.T) {
	got := recordNames([]subscriptionRecord{{Name: "z"}, {Name: "a"}, {Name: "m"}})
	if strings.Join(got, ",") != "a,m,z" {
		t.Fatalf("recordNames = %v", got)
	}
}

func TestStoreVersionIsWritten(t *testing.T) {
	path := withStore(t)
	st, err := loadStore(path)
	if err != nil {
		t.Fatal(err)
	}
	st.upsert(subscriptionRecord{Name: "x", Link: "shampoore://x"})
	if err := st.save(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var file storeFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if file.Version != storeVersion {
		t.Fatalf("version = %d, want %d", file.Version, storeVersion)
	}
	if len(file.Subscriptions) != 1 || file.Subscriptions[0].UpdatedAt.IsZero() {
		t.Fatalf("record = %+v, want a timestamped entry", file.Subscriptions)
	}
	if delta := time.Since(file.Subscriptions[0].UpdatedAt); delta > time.Minute {
		t.Fatalf("updated_at is %s old", delta)
	}
}

func normalizeRawSubscriptionJSON(raw string) (string, error) {
	link, _, err := normalizeSubscription([]byte(raw))
	return link, err
}
