package mobile

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

type ruleSources struct {
	mu    sync.Mutex
	sites []byte
	ips   []byte
}

var cachedRuleSources ruleSources

func SetRuleCatalogs(siteData, ipData []byte) {
	cachedRuleSources.mu.Lock()
	cachedRuleSources.sites = append([]byte(nil), siteData...)
	cachedRuleSources.ips = append([]byte(nil), ipData...)
	cachedRuleSources.mu.Unlock()
}

func ClearRuleCatalogs() {
	SetRuleCatalogs(nil, nil)
}

type RuleCompileResult struct {
	OK       bool   `json:"ok"`
	Error    string `json:"error,omitempty"`
	Rules    int    `json:"rules"`
	Bytes    int    `json:"bytes"`
	Digest   string `json:"digest,omitempty"`
	Path     string `json:"path,omitempty"`
	NeedsDat bool   `json:"needs_dat,omitempty"`
}

func CompileRuleText(name, text, dir string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "local"
	}
	var sites, ips []byte
	cachedRuleSources.mu.Lock()
	sites = append([]byte(nil), cachedRuleSources.sites...)
	ips = append([]byte(nil), cachedRuleSources.ips...)
	cachedRuleSources.mu.Unlock()

	action := shrules.DefaultActionForRole("client")
	result := compileLocal(name, text, dir, action, sites, ips)
	data, err := json.Marshal(result)
	if err != nil {
		return `{"ok":false,"error":"marshal failed"}`
	}
	return string(data)
}

func compileLocal(name, text, dir string, action shrules.Action, sites, ips []byte) RuleCompileResult {
	siteTags, ipTags, err := shrules.RequiredTags(text)
	if err != nil {
		return RuleCompileResult{Error: err.Error()}
	}
	if (len(siteTags) > 0 && len(sites) == 0) || (len(ipTags) > 0 && len(ips) == 0) {
		return RuleCompileResult{
			Error:    "catalog data is required for " + strings.Join(append(siteTags, ipTags...), ", "),
			NeedsDat: true,
		}
	}
	res, err := shrules.PruneAndCompile(shrules.CompileOptions{
		Name:          name,
		Text:          text,
		DefaultAction: action,
	}, sites, ips)
	if err != nil {
		return RuleCompileResult{Error: err.Error()}
	}

	out := RuleCompileResult{OK: true, Rules: res.Rules, Bytes: len(res.Bytes)}
	if digest, ok := artifactDigest(res.Bytes); ok {
		out.Digest = digest
	}
	if strings.TrimSpace(dir) != "" {
		path := filepath.Join(dir, sanitizeRuleName(name)+".shrules")
		if err := writeAtomic(path, res.Bytes); err != nil {
			return RuleCompileResult{Error: err.Error()}
		}
		out.Path = path
	}
	return out
}

func ImportCompiledRules(name string, data []byte, dir string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "imported"
	}
	if _, err := shrules.ReadArtifact(strings.NewReader(string(data))); err != nil {
		out, _ := json.Marshal(RuleCompileResult{Error: err.Error()})
		return string(out)
	}
	if strings.TrimSpace(dir) == "" {
		out, _ := json.Marshal(RuleCompileResult{OK: true, Bytes: len(data)})
		return string(out)
	}
	path := filepath.Join(dir, sanitizeRuleName(name)+".shrules")
	if err := writeAtomic(path, data); err != nil {
		out, _ := json.Marshal(RuleCompileResult{Error: err.Error()})
		return string(out)
	}
	out, _ := json.Marshal(RuleCompileResult{OK: true, Bytes: len(data), Path: path})
	return string(out)
}

func RuleCatalogStatus() string {
	cachedRuleSources.mu.Lock()
	sites := len(cachedRuleSources.sites)
	ips := len(cachedRuleSources.ips)
	cachedRuleSources.mu.Unlock()
	out, _ := json.Marshal(map[string]any{
		"geosite_bytes": sites,
		"geoip_bytes":   ips,
	})
	return string(out)
}

func artifactDigest(data []byte) (string, bool) {
	if len(data) == 0 {
		return "", false
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:8]), true
}

func sanitizeRuleName(name string) string {
	cleaned := strings.TrimSpace(name)

	for strings.Contains(cleaned, "..") {
		cleaned = strings.ReplaceAll(cleaned, "..", ".")
	}
	replacer := strings.NewReplacer("/", "_", "\\", "_", string(os.PathSeparator), "_")
	cleaned = strings.Trim(replacer.Replace(cleaned), ".")
	if cleaned == "" {
		return "rule"
	}
	return cleaned
}

func writeAtomic(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".rule-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
