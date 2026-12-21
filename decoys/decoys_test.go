package decoys

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
)

func TestSWSSiteIsTheMarketTerminal(t *testing.T) {
	site := Site("sws")
	if site == nil {
		t.Fatal("the sws site is missing")
	}

	index, err := fs.ReadFile(site, "index.html")
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	page := string(index)
	for _, want := range []string{
		"PulseMarkets",
		"style.css",
		"app.js",
		"Market Wire",
		"telemetry.v1",
	} {
		if !strings.Contains(page, want) {
			t.Fatalf("index.html is missing %q", want)
		}
	}

	for _, name := range []string{"app.js", "style.css"} {
		if _, err := fs.ReadFile(site, name); err != nil {
			t.Fatalf("%s is missing: %v", name, err)
		}
	}
}

func TestSWSSiteHasNoPlaceholderWording(t *testing.T) {
	site := Site("sws")
	banned := []string{"demo", "mock", "simulat", "test feed", "sws", "demonstration", "example website"}

	for _, name := range []string{"index.html", "app.js", "style.css"} {
		data, err := fs.ReadFile(site, name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		lower := strings.ToLower(string(data))
		for _, word := range banned {
			if strings.Contains(lower, word) {
				t.Fatalf("%s contains placeholder wording %q", name, word)
			}
		}
	}
}

func TestSWSSiteDoesNotShipTheWireProfile(t *testing.T) {
	site := Site("sws")
	if _, err := fs.ReadFile(site, swsengine.FileName); err == nil {
		t.Fatalf("the site ships %s publicly", swsengine.FileName)
	}
}

func TestSWSSiteDoesNotRequestTheWireProfile(t *testing.T) {
	site := Site("sws")
	app, err := fs.ReadFile(site, "app.js")
	if err != nil {
		t.Fatalf("read app.js: %v", err)
	}
	if strings.Contains(string(app), "ws-shape.json") {
		t.Fatal("app.js still fetches the internal wire profile")
	}
}

func TestSWSSiteHasNoRepositoryMetadata(t *testing.T) {
	site := Site("sws")
	for _, name := range []string{".git", "README.md", swsengine.FileName} {
		if _, err := fs.Stat(site, name); err == nil {
			t.Fatalf("the site ships %s", name)
		}
	}
}

func TestExampleWebsiteShapeMatchesTheTunnelProfile(t *testing.T) {
	path := filepath.Join("..", "example_website", swsengine.FileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	parsed, err := swsengine.ParseBytes(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	def := swsengine.Default()
	if !reflect.DeepEqual(parsed, def) {
		t.Fatalf("example_website profile drifted from the tunnel defaults:\n got %+v\nwant %+v", parsed, def)
	}
}

func TestExampleWebsiteShapeIsWellFormed(t *testing.T) {
	path := filepath.Join("..", "example_website", swsengine.FileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var generic map[string]json.RawMessage
	if err := json.Unmarshal(raw, &generic); err != nil {
		t.Fatalf("example profile is not valid JSON: %v", err)
	}
	for _, section := range []string{"frame", "batch", "padding", "pulse", "lifecycle", "decoy", "rate"} {
		if _, ok := generic[section]; !ok {
			t.Fatalf("example profile is missing the %q section", section)
		}
	}
}

func TestLiveKitSiteIsTheConferencingPortal(t *testing.T) {
	site := Site("livekit")
	if site == nil {
		t.Fatal("the livekit site is missing")
	}
	index, err := fs.ReadFile(site, "index.html")
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	page := string(index)
	for _, want := range []string{
		"KakaoCalls",
		"Enterprise Video Conferencing",
		"styles.css",
		"app.js",
		"Meeting ID",
		"Access PIN",
		"Invalid meeting ID or access credentials",
	} {
		if !strings.Contains(page, want) {
			t.Fatalf("index.html is missing %q", want)
		}
	}

	if strings.Contains(page, "WebSocket") || strings.Contains(page, "wss://") {
		t.Fatal("the portal tries to open a real connection")
	}
}

func TestSiteRejectsUnknownNames(t *testing.T) {
	if Site("") != nil {
		t.Fatal("an empty name returned a site")
	}
	if Site("does-not-exist") != nil {
		t.Fatal("an unknown name returned a site")
	}
}
