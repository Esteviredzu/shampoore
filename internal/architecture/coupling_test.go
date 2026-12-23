package architecture

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/panelstore/apppolicy"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps"
	sobjengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sobj"
	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"

	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
)

const modulePath = "github.com/Esteviredzu/shampoore"

func TestCorePackagesDoNotImportConcreteTransports(t *testing.T) {

	transitive := []string{
		modulePath + "/internal/panelstore",
		modulePath + "/internal/panelstore/apppolicy",
		modulePath + "/internal/routeplan",
		modulePath + "/internal/provisioner",
		modulePath + "/internal/multipipe",
		modulePath + "/internal/server/manager",
		modulePath + "/internal/server/logbuf",
		modulePath + "/internal/core/...",
		modulePath + "/internal/app",
	}
	transportPrefix := modulePath + "/internal/transport/"
	for _, pkg := range transitive {
		for _, dep := range listDeps(t, pkg, true) {
			if !strings.HasPrefix(dep, transportPrefix) || dep == modulePath+"/internal/transport" {
				continue
			}
			t.Errorf("%s must not import concrete transport %s", pkg, dep)
		}
	}

	direct := []string{
		modulePath + "/panel/...",
		modulePath + "/cmd/...",
		modulePath + "/mobile",
	}
	allowed := map[string]struct{}{
		modulePath + "/internal/transport": {},

		modulePath + "/internal/transport/all":          {},
		modulePath + "/internal/transport/all/client":   {},
		modulePath + "/internal/transport/all/server":   {},
		modulePath + "/internal/transport/all/metadata": {},
		modulePath + "/internal/transport/all/relay":    {},

		modulePath + "/internal/transport/engine/sws/relay": {},
	}
	for _, pkg := range direct {
		for _, dep := range listDeps(t, pkg, false) {
			if !strings.HasPrefix(dep, transportPrefix) {
				continue
			}
			if _, ok := allowed[dep]; ok {
				continue
			}
			t.Errorf("%s must not import concrete transport %s (use internal/transport/all)", pkg, dep)
		}
	}
}

func listDeps(t *testing.T, pattern string, transitive bool) []string {
	t.Helper()
	format := `{{join .Imports "\n"}}`
	if transitive {
		format = `{{join .Deps "\n"}}`
	}
	out, err := exec.Command("go", "list", "-f", format, pattern).Output()
	if err != nil {
		if strings.Contains(string(out)+err.Error(), "matched no packages") {
			return nil
		}
		t.Fatalf("go list %s: %v", pattern, err)
	}
	return strings.Split(strings.TrimSpace(string(out)), "\n")
}

func TestNoConcreteTransportLiteralsOutsideTransportPackages(t *testing.T) {
	kinds := make([]string, 0, len(app.AllDescriptors()))
	seenKinds := map[string]struct{}{}
	for _, d := range app.AllDescriptors() {
		for _, kind := range append([]string{d.Kind}, d.Aliases...) {
			if kind == "" || kind == "multi" {
				continue
			}
			if _, ok := seenKinds[kind]; ok {
				continue
			}
			seenKinds[kind] = struct{}{}
			kinds = append(kinds, kind)
		}
	}
	if len(kinds) == 0 {
		t.Fatal("no transport descriptors registered")
	}
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	skipNames := map[string]struct{}{
		".git": {}, "bin": {}, "dist": {}, "vendor": {}, "docs": {},
		"configs": {}, "examples": {}, "pic": {}, "transport": {},
		"provider": {}, "architecture": {}, "decoys": {},
	}
	ext := map[string]struct{}{
		".go": {}, ".js": {}, ".html": {}, ".tmpl": {},
		".json": {}, ".yaml": {}, ".yml": {},
	}
	forbidden := make([]*regexp.Regexp, 0, len(kinds))
	for _, kind := range kinds {
		forbidden = append(forbidden, regexp.MustCompile(`["'`+"`"+`]`+regexp.QuoteMeta(kind)+`["'`+"`"+`]`))
	}
	walkErr := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if _, skip := skipNames[info.Name()]; skip {
				return filepath.SkipDir
			}
			if strings.HasPrefix(info.Name(), ".") && path != root {
				return filepath.SkipDir
			}
			return nil
		}
		if _, ok := ext[strings.ToLower(filepath.Ext(path))]; !ok {
			return nil
		}
		if strings.HasSuffix(path, "_test.go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := string(data)
		for i, re := range forbidden {
			if re.MatchString(text) {
				rel, _ := filepath.Rel(root, path)
				t.Errorf("%s hardcodes transport %q; use app.Descriptor/Capabilities metadata", rel, kinds[i])
			}
		}
		return nil
	})
	if walkErr != nil {
		t.Fatal(walkErr)
	}
}

func TestRegisteredDescriptorsHaveConsistentCapabilities(t *testing.T) {
	policy := apppolicy.Policy{}
	for _, d := range app.AllDescriptors() {
		if strings.TrimSpace(d.Kind) == "" || strings.TrimSpace(d.DisplayName) == "" {
			t.Errorf("descriptor %q has empty kind/display name", d.Kind)
		}
		if d.Defaults == nil {
			t.Errorf("%s: Defaults are required", d.Kind)
		}

		if d.Caps.Multi == nil {
			for _, role := range []string{app.RoleClient, app.RoleServer} {
				if _, err := d.Builder(role); err != nil {
					t.Errorf("%s: no %s builder: %v", d.Kind, role, err)
				}
			}
		}
		if !policy.Known(d.Kind) {
			t.Errorf("%s: panelstore policy does not know the descriptor", d.Kind)
		}
		seenFields := map[string]struct{}{}
		for _, field := range d.Fields {
			if field.Key == "" {
				t.Errorf("%s: empty field key", d.Kind)
			}
			if _, dup := seenFields[field.Key]; dup {
				t.Errorf("%s: duplicate field %q", d.Kind, field.Key)
			}
			seenFields[field.Key] = struct{}{}
			switch field.Type {
			case app.FieldTypeText, app.FieldTypePassword, app.FieldTypeNumber, app.FieldTypeBool:
			default:
				t.Errorf("%s: field %q has unknown type %q", d.Kind, field.Key, field.Type)
			}
		}
		if d.Caps.Client == nil && d.Caps.Server == nil && d.Caps.Relay == nil && d.Caps.Multi == nil {
			t.Errorf("%s: descriptor exposes no usable capability", d.Kind)
		}
		if d.Caps.Client != nil && d.Caps.Link == nil && d.EncodeURL == nil {
			t.Errorf("%s: client config without LinkCodec cannot be rendered as shampoore://", d.Kind)
		}
		if got, want := policy.SupportsRelay(d.Kind), d.Caps.Relay != nil; got != want {
			t.Errorf("%s: SupportsRelay=%v, Caps.Relay=%v", d.Kind, got, want)
		}
		if d.Caps.Relay != nil {
			if strings.TrimSpace(d.RelayUpstreamAddr()) == "" {
				t.Errorf("%s: relay upstream is empty", d.Kind)
			}
			if d.Caps.Relay.RelaySecrets() == nil {
				t.Errorf("%s: relay secrets must be an explicit slice", d.Kind)
			}
		}
		if d.Caps.Multi != nil {
			strategies := d.Caps.Multi.Strategies()
			if len(strategies) == 0 {
				t.Errorf("%s: multi composer exposes no strategies", d.Kind)
			}
			for _, strategy := range strategies {
				if strategy.ID == "" {
					t.Errorf("%s: empty multi strategy id", d.Kind)
				}
			}
		}
		if d.Caps.Secrets != nil {
			for _, spec := range d.Caps.Secrets.SecretSpecs() {
				if spec.Key == "" {
					t.Errorf("%s: empty secret key", d.Kind)
				}
				if spec.Generator.Kind == "" {
					t.Errorf("%s: secret %q has no generator", d.Kind, spec.Key)
				}
			}
		}
	}
	for _, kind := range policy.MultiKinds() {
		d, ok := app.DescriptorFor(kind)
		if !ok || d.Caps.Multi == nil {
			t.Errorf("policy reports multi kind %q without Caps.Multi", kind)
		}
		if len(policy.MultiStrategies(kind)) == 0 {
			t.Errorf("policy reports no strategies for multi kind %q", kind)
		}
	}
	_ = panelstore.DescriptorPolicy{}
}

func TestCompositionRootCoversEveryTransport(t *testing.T) {
	entries, err := os.ReadDir("../transport")
	if err != nil {
		t.Fatal(err)
	}

	allSource, err := os.ReadFile("../transport/all/metadata/metadata.go")
	if err != nil {
		t.Fatal(err)
	}
	all := string(allSource)

	sharedHosts := map[string]struct{}{
		"muserserver": {},
		"netpolicy":   {},

		"engine": {},
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || name == "all" {
			continue
		}
		if _, ok := sharedHosts[name]; ok {
			if _, err := os.Stat("../transport/" + name + "/register.go"); err == nil {
				t.Errorf("internal/transport/%s is a shared host and must not register a descriptor", name)
			}
			if strings.Contains(all, modulePath+"/internal/transport/"+name+`"`) {
				t.Errorf("the metadata composition root must not import the shared host %s", name)
			}
			continue
		}
		if _, err := os.Stat("../transport/" + name + "/register.go"); err != nil {
			t.Errorf("internal/transport/%s is a transport package without register.go", name)
			continue
		}
		importPath := modulePath + "/internal/transport/" + name
		if !strings.Contains(all, importPath) {
			t.Errorf("internal/transport/all/metadata does not import %s", importPath)
		}
	}
}

func TestNoVendorNamesInCore(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	vendors := []*regexp.Regexp{
		regexp.MustCompile(`(?i)\bminio\b`),
		regexp.MustCompile(`(?i)\bjellyfin\b`),
		regexp.MustCompile(`(?i)\blivekit\b`),
		regexp.MustCompile(`(?i)AWS4-HMAC-SHA256`),
	}
	allowedDirs := map[string]struct{}{
		"transport": {}, "provider": {}, "docs": {}, "examples": {}, "configs": {},
		"testutil": {}, "relay": {}, "architecture": {}, "decoys": {},
	}
	ext := map[string]struct{}{".go": {}, ".tmpl": {}, ".js": {}, ".json": {}, ".yaml": {}, ".yml": {}}
	walkErr := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			name := info.Name()
			if strings.HasPrefix(name, ".") && path != root {
				return filepath.SkipDir
			}
			switch name {
			case "bin", "dist", "vendor", "third_party", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		if strings.HasSuffix(path, "_test.go") {
			return nil
		}
		if _, ok := ext[strings.ToLower(filepath.Ext(path))]; !ok {
			return nil
		}
		for _, dir := range strings.Split(rel, string(filepath.Separator)) {
			if _, ok := allowedDirs[dir]; ok {
				return nil
			}
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, re := range vendors {
			if re.Match(data) {
				t.Errorf("%s names a vendor-specific transport; move the rule into its transport package", rel)
				break
			}
		}
		return nil
	})
	if walkErr != nil {
		t.Fatal(walkErr)
	}
}

func TestEveryTransportDeclaresAKnownEngine(t *testing.T) {
	engines := app.AllEngines()
	if len(engines) == 0 {
		t.Fatal("no engines are registered")
	}
	known := make(map[string]struct{}, len(engines))
	for _, e := range engines {
		if strings.TrimSpace(e.Kind) == "" {
			t.Errorf("engine with empty kind: %+v", e)
		}
		if strings.TrimSpace(e.DisplayName) == "" {
			t.Errorf("engine %q has an empty display name", e.Kind)
		}
		if _, dup := known[e.Kind]; dup {
			t.Errorf("engine %q is registered twice", e.Kind)
		}
		known[e.Kind] = struct{}{}
	}

	used := map[string]int{}
	for _, d := range app.AllDescriptors() {
		if d.Caps.Multi != nil {
			if d.Engine != "" {
				t.Errorf("%s is an aggregator and must not declare an engine (got %q)", d.Kind, d.Engine)
			}
			continue
		}
		engine := strings.TrimSpace(d.Engine)
		if engine == "" {
			t.Errorf("%s: transport has no Engine", d.Kind)
			continue
		}
		if _, ok := known[engine]; !ok {
			t.Errorf("%s: unknown engine %q", d.Kind, engine)
			continue
		}
		if _, ok := d.EngineInfo(); !ok {
			t.Errorf("%s: EngineInfo() does not resolve %q", d.Kind, engine)
		}
		if app.EngineLabel(d.Kind) == "" {
			t.Errorf("%s: EngineLabel() is empty for engine %q", d.Kind, engine)
		}
		used[engine]++
	}
	for engine := range known {
		if used[engine] == 0 {
			t.Errorf("engine %q is registered but no transport uses it", engine)
		}
	}
}

func TestEveryEngineHasAPackage(t *testing.T) {

	reusable := map[string]struct{}{
		shttps.Kind:     {},
		swsengine.Kind:  {},
		"meet":          {},
		sobjengine.Kind: {},
	}

	entries, err := os.ReadDir("../transport/engine")
	if err != nil {
		t.Fatal(err)
	}
	packages := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		packages[entry.Name()] = struct{}{}
	}
	for kind := range reusable {
		if _, ok := packages[kind]; !ok {
			t.Errorf("engine %q has no internal/transport/engine/%s package", kind, kind)
		}
		if _, ok := app.EngineFor(kind); !ok {
			t.Errorf("engine %q has a package but is not registered", kind)
		}
	}
	for name := range packages {
		if _, ok := reusable[name]; !ok {
			t.Errorf("internal/transport/engine/%s is not a reusable engine; keep the code in its transport package", name)
		}
	}
}
