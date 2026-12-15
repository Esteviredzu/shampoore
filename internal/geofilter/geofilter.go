package geofilter

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

const stateFileName = "rules.state.json"

type Action = shrules.Action

const (
	ActionBypass = shrules.ActionBypass
	ActionBlock  = shrules.ActionBlock
	ActionProxy  = shrules.ActionProxy
)

type RuleSet struct {
	Name  string   `json:"name"`
	CIDRs []string `json:"cidrs"`
	Lines []string `json:"lines,omitempty"`

	Count   int    `json:"count"`
	Enabled bool   `json:"enabled"`
	Action  Action `json:"action"`
}

type Query struct {
	Host string

	Addr netip.Addr

	Default Action
}

type Decision struct {
	Action  Action
	Matched bool

	Profile string
}

type compiledProfile struct {
	name     string
	lines    []string
	text     []byte
	artifact []byte
	profile  *shrules.Profile
	defaultA Action
}

func (c *compiledProfile) source() []byte {
	if len(c.artifact) > 0 {
		return c.artifact
	}
	return c.text
}

type ruleSnapshot struct {
	rules     []RuleSet
	enabled   map[string]bool
	compiled  []*compiledProfile
	statePath string
	version   uint64
	active    bool
	hasDomain bool
}

type Filter struct {
	action Action
	snap   atomic.Pointer[ruleSnapshot]

	mu      sync.Mutex
	loadMu  sync.Mutex
	saveMu  sync.Mutex
	version uint64
	written uint64
}

func NewFilter(action Action) *Filter {
	if action == "" {
		action = ActionProxy
	}
	f := &Filter{action: action}
	f.snap.Store(&ruleSnapshot{
		enabled: make(map[string]bool),
	})
	return f
}

func (f *Filter) Action() Action { return f.action }

func (f *Filter) LoadDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	f.loadMu.Lock()
	defer f.loadMu.Unlock()

	var firstErr error

	type profileFiles struct {
		text     string
		artifact string
	}
	byName := make(map[string]*profileFiles, len(entries))
	order := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || strings.HasPrefix(e.Name(), ".") || e.Name() == stateFileName {
			continue
		}
		ext := strings.ToLower(filepath.Ext(e.Name()))
		switch ext {
		case ".txt", ".rules", ".shrules", ".json":
		default:
			continue
		}
		name := strings.TrimSuffix(e.Name(), filepath.Ext(e.Name()))
		files, ok := byName[name]
		if !ok {
			files = &profileFiles{}
			byName[name] = files
			order = append(order, name)
		}
		path := filepath.Join(dir, e.Name())
		if ext == ".shrules" {
			files.artifact = path
			continue
		}

		if files.text == "" || textPreference(ext) < textPreference(strings.ToLower(filepath.Ext(files.text))) {
			files.text = path
		}
	}

	rules := make([]RuleSet, 0, len(byName))
	sources := make(map[string]profileSources, len(byName))
	for _, name := range order {
		files := byName[name]
		set, src, err := loadProfile(name, files.text, files.artifact, f.action)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("load rule %q: %w", name, err)
			}
			continue
		}
		rules = append(rules, set)
		sources[name] = src
	}

	statePath := filepath.Join(dir, stateFileName)
	diskState, err := readStateFile(statePath)
	if err != nil && firstErr == nil {
		firstErr = err
	}

	known := make(map[string]struct{}, len(rules))
	for _, rs := range rules {
		known[rs.Name] = struct{}{}
	}

	for {
		base := f.snap.Load()
		enabled := mergeEnabled(base, diskState)
		for name := range enabled {
			if _, ok := known[name]; !ok {
				delete(enabled, name)
			}
		}

		for i := range rules {
			rules[i].Enabled = enabled[rules[i].Name]
		}
		compiled, compileErr := compileProfiles(rules, sources, f.action)
		if compileErr != nil && firstErr == nil {
			firstErr = compileErr
		}

		snap := &ruleSnapshot{
			rules:     rules,
			enabled:   enabled,
			compiled:  compiled,
			statePath: statePath,
		}
		for _, cp := range compiled {
			if !enabled[cp.name] || cp.profile == nil {
				continue
			}
			snap.active = snap.active || cp.profile.Active()
			snap.hasDomain = snap.hasDomain || cp.profile.HasDomainRules()
		}

		f.mu.Lock()
		if f.snap.Load() == base {
			f.version++
			snap.version = f.version
			f.snap.Store(snap)
			f.mu.Unlock()
			return firstErr
		}
		f.mu.Unlock()
	}
}

func textPreference(ext string) int {
	switch ext {
	case ".rules":
		return 0
	case ".txt":
		return 1
	case ".json":
		return 2
	}
	return 3
}

func (f *Filter) LoadFiles(paths []string) error {
	f.loadMu.Lock()
	defer f.loadMu.Unlock()

	rules := make([]RuleSet, 0, len(paths))
	sources := make(map[string]profileSources, len(paths))
	enabled := make(map[string]bool, len(paths))
	used := make(map[string]bool, len(paths))

	for _, raw := range paths {
		path := strings.TrimSpace(raw)
		if path == "" {
			continue
		}
		name := uniqueRuleName(path, used)
		used[name] = true

		var (
			set RuleSet
			src profileSources
			err error
		)
		if looksLikeArtifact(path) {
			set, src, err = loadProfile(name, "", path, f.action)
		} else {
			set, src, err = loadProfile(name, path, "", f.action)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		set.Enabled = true
		rules = append(rules, set)
		sources[name] = src
		enabled[name] = true
	}

	compiled, err := compileProfiles(rules, sources, f.action)
	if err != nil {
		return err
	}

	snap := &ruleSnapshot{
		rules:    rules,
		enabled:  enabled,
		compiled: compiled,
	}
	for _, cp := range compiled {
		if !enabled[cp.name] || cp.profile == nil {
			continue
		}
		snap.active = snap.active || cp.profile.Active()
		snap.hasDomain = snap.hasDomain || cp.profile.HasDomainRules()
	}

	f.mu.Lock()
	f.version++
	snap.version = f.version
	f.snap.Store(snap)
	f.mu.Unlock()
	return nil
}

func uniqueRuleName(path string, used map[string]bool) string {
	base := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	if base == "" || base == "." {
		base = "rules"
	}
	name := base
	for i := 2; used[name]; i++ {
		name = fmt.Sprintf("%s#%d", base, i)
	}
	return name
}

func looksLikeArtifact(path string) bool {
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	defer file.Close()
	var magic [4]byte
	if _, err := io.ReadFull(file, magic[:]); err != nil {
		return false
	}
	return string(magic[:]) == "SHRL"
}

type profileSources struct {
	text     []byte
	artifact []byte
}

func loadProfile(name, textPath, artifactPath string, defaultAction Action) (RuleSet, profileSources, error) {
	var src profileSources

	if artifactPath != "" {
		data, err := os.ReadFile(artifactPath)
		if err != nil {
			return RuleSet{}, src, err
		}
		if _, err := shrules.ReadArtifact(bytes.NewReader(data)); err != nil {
			return RuleSet{}, src, fmt.Errorf("%s: %w", filepath.Base(artifactPath), err)
		}
		src.artifact = data
	}

	set := RuleSet{Name: name, Action: defaultAction}
	switch {
	case textPath != "":
		data, err := os.ReadFile(textPath)
		if err != nil {
			return RuleSet{}, src, err
		}
		ext := strings.ToLower(filepath.Ext(textPath))
		text := shrules.TrimBOM(string(data))
		if ext == ".json" {
			var js struct {
				CIDRs []string `json:"cidrs"`
			}
			if err := json.Unmarshal(data, &js); err != nil {
				return RuleSet{}, src, fmt.Errorf("%s: %w", filepath.Base(textPath), err)
			}
			text = strings.Join(convertLegacyCIDRs(js.CIDRs), "\n")
		}
		src.text = []byte(text)

		if parsed, err := shrules.Parse(text); err == nil {
			set.Count = len(parsed)
			for _, rule := range parsed {
				set.Lines = append(set.Lines, rule.String())
				if rule.Selector.Kind == shrules.KindIP {
					set.CIDRs = append(set.CIDRs, rule.Selector.Value)
				}
			}
		} else if len(src.artifact) == 0 {
			return RuleSet{}, src, err
		}

	case len(src.artifact) > 0:
		art, _ := shrules.ReadArtifact(bytes.NewReader(src.artifact))
		if art != nil {
			set.Count = len(art.Rules)
			set.CIDRs = ipLines(art.Rules)
		}

	default:
		return RuleSet{}, src, fmt.Errorf("profile has neither text nor artifact")
	}

	return set, src, nil
}

func convertLegacyCIDRs(cidrs []string) []string {
	out := make([]string, 0, len(cidrs))
	for _, raw := range cidrs {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if !strings.Contains(line, "/") {
			if ip := net.ParseIP(line); ip != nil {
				if v4 := ip.To4(); v4 != nil {
					line += "/32"
				} else {
					line += "/128"
				}
			}
		}
		out = append(out, line)
	}
	return out
}

func ipLines(rules []shrules.Rule) []string {
	var out []string
	for _, rule := range rules {
		if rule.Selector.Kind == shrules.KindIP {
			out = append(out, rule.Selector.Value)
		}
	}
	return out
}

func compileProfiles(rules []RuleSet, sources map[string]profileSources, defaultAction Action) ([]*compiledProfile, error) {
	out := make([]*compiledProfile, 0, len(rules))
	for _, rs := range rules {
		src := sources[rs.Name]
		cp := &compiledProfile{
			name:     rs.Name,
			lines:    append([]string(nil), rs.Lines...),
			text:     src.text,
			artifact: src.artifact,
			defaultA: defaultAction,
		}
		if rs.Enabled {
			profile, err := compileProfile(rs.Name, cp.source(), defaultAction)
			if err != nil {
				return nil, err
			}
			cp.profile = profile
		}
		out = append(out, cp)
	}
	return out, nil
}

func compileProfile(name string, raw []byte, defaultAction Action) (*shrules.Profile, error) {
	if len(raw) == 0 {
		return shrules.NewProfile(name, nil, defaultAction, nil)
	}
	if len(raw) >= 4 && string(raw[:4]) == "SHRL" {
		art, err := shrules.ReadArtifact(bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		return shrules.ProfileFromArtifact(name, art)
	}
	rules, err := shrules.Parse(shrules.TrimBOM(string(raw)))
	if err != nil {
		return nil, err
	}
	return shrules.NewProfile(name, rules, defaultAction, nil)
}

func readStateFile(path string) (map[string]bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read rules state: %w", err)
	}
	var state map[string]bool
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("parse rules state: %w", err)
	}
	return state, nil
}

func mergeEnabled(base *ruleSnapshot, diskState map[string]bool) map[string]bool {
	enabled := make(map[string]bool, len(diskState))
	if base != nil {
		for name, on := range base.enabled {
			enabled[name] = on
		}
	}
	for name, on := range diskState {
		if _, ok := enabled[name]; !ok {
			enabled[name] = on
		}
	}
	return enabled
}

func (f *Filter) Match(ip net.IP) bool {
	_, ok := f.MatchAction(ip)
	return ok
}

func (f *Filter) MatchAction(ip net.IP) (Action, bool) {
	addr, ok := netipFromIP(ip)
	if !ok {
		return "", false
	}
	d := f.Decide(Query{Addr: addr})
	return d.Action, d.Matched
}

func netipFromIP(ip net.IP) (netip.Addr, bool) {
	if ip == nil {
		return netip.Addr{}, false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

func (f *Filter) Decide(q Query) Decision {
	snap := f.snap.Load()
	if snap == nil {
		return Decision{Action: f.defaultFor(q), Matched: false}
	}
	for _, cp := range snap.compiled {
		if !snap.enabled[cp.name] || cp.profile == nil || !cp.profile.Active() {
			continue
		}
		if action, ok := cp.profile.Decide(q.Host, q.Addr); ok {
			return Decision{Action: action, Matched: true, Profile: cp.name}
		}
	}
	return Decision{Action: f.defaultFor(q), Matched: false}
}

func (f *Filter) DecideHost(host string, addr netip.Addr) Decision {
	return f.Decide(Query{Host: host, Addr: addr})
}

func (f *Filter) DecideIP(addr netip.Addr) Decision {
	return f.Decide(Query{Addr: addr})
}

func (f *Filter) defaultFor(q Query) Action {
	if q.Default != "" {
		return q.Default
	}
	return f.action
}

func (f *Filter) Active() bool {
	snap := f.snap.Load()
	return snap != nil && snap.active
}

func (f *Filter) HasDomainRules() bool {
	snap := f.snap.Load()
	return snap != nil && snap.hasDomain
}

func (f *Filter) Rules() []RuleSet {
	snap := f.snap.Load()
	if snap == nil {
		return []RuleSet{}
	}
	out := make([]RuleSet, len(snap.rules))
	for i, rs := range snap.rules {
		out[i] = rs
		out[i].CIDRs = append([]string(nil), rs.CIDRs...)
		out[i].Lines = append([]string(nil), rs.Lines...)
		out[i].Enabled = snap.enabled[rs.Name]
	}
	return out
}

func (f *Filter) SetEnabled(name string, on bool) error {
	f.mu.Lock()
	cur := f.snap.Load()
	if cur == nil {
		f.mu.Unlock()
		return fmt.Errorf("rule %q not found", name)
	}
	idx := -1
	for i := range cur.rules {
		if cur.rules[i].Name == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		f.mu.Unlock()
		return fmt.Errorf("rule %q not found", name)
	}

	rules := make([]RuleSet, len(cur.rules))
	copy(rules, cur.rules)
	rules[idx].Enabled = on

	enabled := make(map[string]bool, len(cur.enabled)+1)
	for ruleName, ruleOn := range cur.enabled {
		enabled[ruleName] = ruleOn
	}
	enabled[name] = on

	sources := make(map[string]profileSources, len(cur.compiled))
	for _, cp := range cur.compiled {
		sources[cp.name] = profileSources{text: cp.text, artifact: cp.artifact}
	}
	compiled, err := compileProfiles(rules, sources, f.action)
	if err != nil {
		f.mu.Unlock()
		return err
	}

	snap := &ruleSnapshot{
		rules:     rules,
		enabled:   enabled,
		compiled:  compiled,
		statePath: cur.statePath,
	}
	for _, cp := range compiled {
		if !enabled[cp.name] || cp.profile == nil {
			continue
		}
		snap.active = snap.active || cp.profile.Active()
		snap.hasDomain = snap.hasDomain || cp.profile.HasDomainRules()
	}

	f.version++
	snap.version = f.version
	f.snap.Store(snap)
	f.mu.Unlock()

	return f.saveState(snap)
}

func (f *Filter) EnabledCIDRs() []string {
	snap := f.snap.Load()
	if snap == nil {
		return nil
	}
	var out []string
	for _, rs := range snap.rules {
		if snap.enabled[rs.Name] {
			out = append(out, rs.CIDRs...)
		}
	}
	return out
}

func (f *Filter) saveState(snap *ruleSnapshot) error {
	if snap == nil || snap.statePath == "" {
		return nil
	}
	state := make(map[string]bool, len(snap.rules))
	for _, rs := range snap.rules {
		state[rs.Name] = snap.enabled[rs.Name]
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal rules state: %w", err)
	}

	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if snap.version < f.written {
		return nil
	}
	tmp, err := os.CreateTemp(filepath.Dir(snap.statePath), ".rules-state-*.tmp")
	if err != nil {
		return fmt.Errorf("create rules state temp: %w", err)
	}
	tmpName := tmp.Name()
	if err := tmp.Chmod(0644); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("chmod rules state temp: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("write rules state temp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close rules state temp: %w", err)
	}
	if err := os.Rename(tmpName, snap.statePath); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("replace rules state: %w", err)
	}
	f.written = snap.version
	return nil
}

func (f *Filter) ProfileNames() []string {
	snap := f.snap.Load()
	if snap == nil {
		return nil
	}
	out := make([]string, 0, len(snap.rules))
	for _, rs := range snap.rules {
		out = append(out, rs.Name)
	}
	sort.Strings(out)
	return out
}
