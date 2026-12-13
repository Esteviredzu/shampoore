package panel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/shrules"
)

const (
	defaultSiteCatalogURL = "https://raw.githubusercontent.com/Loyalsoldier/v2ray-rules-dat/release/geosite.dat"
	defaultIPCatalogURL   = "https://raw.githubusercontent.com/Loyalsoldier/v2ray-rules-dat/release/geoip.dat"

	maxCatalogBytes = int64(64 << 20)
)

type catalogCache struct {
	mu      sync.Mutex
	sites   []byte
	ips     []byte
	siteURL string
	ipURL   string

	siteErr string
	ipErr   string

	artifacts map[string]compiledArtifact
}

type compiledArtifact struct {
	data   []byte
	digest string
	at     time.Time
}

func newCatalogCache() *catalogCache {
	return &catalogCache{
		siteURL:   defaultSiteCatalogURL,
		ipURL:     defaultIPCatalogURL,
		artifacts: make(map[string]compiledArtifact),
	}
}

type catalogState struct {
	SiteURL    string    `json:"site_url"`
	IPURL      string    `json:"ip_url"`
	SiteBytes  int       `json:"site_bytes"`
	IPBytes    int       `json:"ip_bytes"`
	SiteError  string    `json:"site_error,omitempty"`
	IPError    string    `json:"ip_error,omitempty"`
	UpdatedAt  time.Time `json:"updated_at,omitempty"`
	Compressed int       `json:"artifact_bytes"`
}

func (c *catalogCache) state() catalogState {
	c.mu.Lock()
	defer c.mu.Unlock()
	total := 0
	var newest time.Time
	for _, item := range c.artifacts {
		total += len(item.data)
		if item.at.After(newest) {
			newest = item.at
		}
	}
	return catalogState{
		SiteURL:    c.siteURL,
		IPURL:      c.ipURL,
		SiteBytes:  len(c.sites),
		IPBytes:    len(c.ips),
		SiteError:  c.siteErr,
		IPError:    c.ipErr,
		UpdatedAt:  newest,
		Compressed: total,
	}
}

func (c *catalogCache) setSources(siteURL, ipURL string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if strings.TrimSpace(siteURL) != "" {
		c.siteURL = strings.TrimSpace(siteURL)
	}
	if strings.TrimSpace(ipURL) != "" {
		c.ipURL = strings.TrimSpace(ipURL)
	}
}

func (c *catalogCache) setData(kind shrules.RefKind, data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if kind == shrules.RefIP {
		c.ips = data
		c.ipErr = ""
		return
	}
	c.sites = data
	c.siteErr = ""
}

func (c *catalogCache) payload(ctx context.Context, client *http.Client, siteTags, ipTags []string) (siteData, ipData []byte, err error) {
	c.mu.Lock()
	sites, ips := c.sites, c.ips
	c.mu.Unlock()

	if len(siteTags) > 0 && len(sites) == 0 {
		data, downloadErr := c.download(ctx, client, shrules.RefSite)
		if downloadErr != nil {
			return nil, nil, downloadErr
		}
		sites = data
	}
	if len(ipTags) > 0 && len(ips) == 0 {
		data, downloadErr := c.download(ctx, client, shrules.RefIP)
		if downloadErr != nil {
			return nil, nil, downloadErr
		}
		ips = data
	}
	return sites, ips, nil
}

func (c *catalogCache) download(ctx context.Context, client *http.Client, kind shrules.RefKind) ([]byte, error) {
	c.mu.Lock()
	url := c.siteURL
	label := "geosite.dat"
	if kind == shrules.RefIP {
		url = c.ipURL
		label = "geoip.dat"
	}
	c.mu.Unlock()

	reqCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		c.recordError(kind, err)
		return nil, fmt.Errorf("%s: %w", label, err)
	}
	if client == nil {
		client = &http.Client{Timeout: 90 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		c.recordError(kind, err)
		return nil, fmt.Errorf("%s: %w", label, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		err := fmt.Errorf("%s: %s returned %s", label, url, resp.Status)
		c.recordError(kind, err)
		return nil, err
	}
	data, err := readLimited(resp.Body, maxCatalogBytes)
	if err != nil {
		c.recordError(kind, err)
		return nil, fmt.Errorf("%s: %w", label, err)
	}

	if len(data) == 0 || bytes.HasPrefix(bytes.TrimSpace(data), []byte("<")) {
		err := fmt.Errorf("%s: %s did not return a binary catalog", label, url)
		c.recordError(kind, err)
		return nil, err
	}

	c.mu.Lock()
	if kind == shrules.RefIP {
		c.ips = data
		c.ipErr = ""
	} else {
		c.sites = data
		c.siteErr = ""
	}
	c.mu.Unlock()
	return data, nil
}

func (c *catalogCache) recordError(kind shrules.RefKind, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if kind == shrules.RefIP {
		c.ipErr = err.Error()
		return
	}
	c.siteErr = err.Error()
}

func (c *catalogCache) compile(ctx context.Context, client *http.Client, name, text string, action shrules.Action) ([]byte, string, error) {
	siteTags, ipTags, err := shrules.RequiredTags(text)
	if err != nil {
		return nil, "", err
	}

	var siteData, ipData []byte
	if len(siteTags) > 0 || len(ipTags) > 0 {
		siteData, ipData, err = c.payload(ctx, client, siteTags, ipTags)
		if err != nil {
			return nil, "", err
		}
	}

	key := artifactKey(name, text, action, siteTags, ipTags, len(siteData), len(ipData))
	c.mu.Lock()
	if cached, ok := c.artifacts[name]; ok && cached.digest == key {
		c.mu.Unlock()
		return cached.data, cached.digest, nil
	}
	c.mu.Unlock()

	res, err := shrules.PruneAndCompile(shrules.CompileOptions{
		Name:          name,
		Text:          text,
		DefaultAction: action,
	}, siteData, ipData)
	if err != nil {
		return nil, "", err
	}

	sum := sha256.Sum256(res.Bytes)
	digest := hex.EncodeToString(sum[:8])
	c.mu.Lock()
	c.artifacts[name] = compiledArtifact{data: res.Bytes, digest: digest, at: time.Now()}
	c.mu.Unlock()
	return res.Bytes, digest, nil
}

func (c *catalogCache) artifact(name string) ([]byte, string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	item, ok := c.artifacts[name]
	if !ok {
		return nil, "", false
	}
	return item.data, item.digest, true
}

func (c *catalogCache) forget(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.artifacts, name)
}

func artifactKey(name, text string, action shrules.Action, siteTags, ipTags []string, siteLen, ipLen int) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{
		name, text, string(action),
		strings.Join(siteTags, ","), strings.Join(ipTags, ","),
		fmt.Sprint(siteLen), fmt.Sprint(ipLen),
	}, "\x00")))
	return hex.EncodeToString(sum[:8])
}

func readLimited(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("catalog is larger than %d bytes", limit)
	}
	return data, nil
}

func ruleTextPath(dir, name string) string {
	return filepath.Join(dir, sanitizeName(name)+".txt")
}

func artifactPath(dir, name string) string {
	return filepath.Join(dir, sanitizeName(name)+".shrules")
}

func writeArtifactFileAtomic(path string, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	return writeGeoRuleFileAtomic(path, data)
}

func (a *API) compiledRulesForNode(ctx context.Context, node panelstore.Node) (map[string][]byte, error) {
	if a.filter == nil || strings.TrimSpace(a.rulesDir) == "" {
		return nil, nil
	}
	bindings, err := a.store.ListGeoRuleBindings(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]byte)
	for _, rule := range a.filter.Rules() {
		if !rule.Enabled {
			continue
		}
		if ids, ok := bindings[rule.Name]; ok && len(ids) > 0 && !containsID(ids, node.ID) {
			continue
		}
		data, _, ok := a.catalogs.artifact(rule.Name)
		if !ok {

			compiled, _, cerr := a.compileRule(ctx, rule.Name, rule.Lines, rule.Action)
			if cerr != nil {
				if a.logger != nil {
					a.logger.Warn("panel: compile rule "+rule.Name+": ", cerr)
				}
				continue
			}
			data = compiled
		}
		out[rule.Name] = data
	}
	return out, nil
}

func (a *API) compileRule(ctx context.Context, name string, lines []string, action shrules.Action) ([]byte, string, error) {
	if a.catalogs == nil {
		a.catalogs = newCatalogCache()
	}
	text := strings.Join(lines, "\n")
	data, digest, err := a.catalogs.compile(ctx, a.geoClient, name, text, action)
	if err != nil {
		return nil, "", err
	}
	if dir := strings.TrimSpace(a.rulesDir); dir != "" {
		if werr := writeArtifactFileAtomic(artifactPath(dir, name), data); werr != nil && a.logger != nil {
			a.logger.Warn("panel: write artifact "+name+": ", werr)
		}
	}
	return data, digest, nil
}

func containsID(ids []int64, id int64) bool {
	for _, candidate := range ids {
		if candidate == id {
			return true
		}
	}
	return false
}

func removeArtifact(dir, name string) {
	if strings.TrimSpace(dir) == "" {
		return
	}
	_ = os.Remove(artifactPath(dir, name))
}

func (a *API) ensureArtifact(ctx context.Context, name string) {
	if dir := strings.TrimSpace(a.rulesDir); dir != "" {
		if _, err := os.Stat(artifactPath(dir, name)); err == nil {
			if _, _, ok := a.catalogs.artifact(name); ok {
				return
			}
		}
	}
	if a.filter == nil {
		return
	}
	for _, rule := range a.filter.Rules() {
		if rule.Name != name {
			continue
		}
		if _, _, err := a.compileRule(ctx, name, rule.Lines, rule.Action); err != nil && a.logger != nil {
			a.logger.Warn("panel: compile rule "+name+": ", err)
		}
		return
	}
}

func (a *API) reloadLocalServer(ctx context.Context) {
	if a.sup == nil || !a.sup.IsRunning() {
		return
	}
	if a.client != nil {
		if err := a.client.ReloadRules(a.rulesDir); err == nil {
			return
		}
	}
	a.geoMu.Lock()
	defer a.geoMu.Unlock()
	if err := a.sup.Stop(); err != nil {
		if a.logger != nil {
			a.logger.Warn("panel: stop server for rules reload: ", err)
		}
		return
	}
	if err := a.sup.Start(); err != nil && a.logger != nil {
		a.logger.Warn("panel: start server for rules reload: ", err)
	}
}
