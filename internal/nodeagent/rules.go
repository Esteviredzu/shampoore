package nodeagent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type ruleSyncConfig struct {
	Dir string

	URL string

	Secret string

	Client *http.Client
}

type RulesSync struct {
	cfg     ruleSyncConfig
	control ControlClient

	digests map[string]string
}

func NewRulesSync(cfg ruleSyncConfig, control ControlClient) *RulesSync {
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 60 * time.Second}
	}
	return &RulesSync{cfg: cfg, control: control, digests: map[string]string{}}
}

var ErrRulesDisabled = fmt.Errorf("nodeagent: rule sync is not configured")

func (s *RulesSync) Sync(ctx context.Context) (bool, error) {
	if s == nil || strings.TrimSpace(s.cfg.Dir) == "" || strings.TrimSpace(s.cfg.URL) == "" {
		return false, ErrRulesDisabled
	}

	names, err := s.list(ctx)
	if err != nil {
		return false, err
	}
	if err := os.MkdirAll(s.cfg.Dir, 0o755); err != nil {
		return false, err
	}

	changed := false
	seen := make(map[string]struct{}, len(names))
	for name := range names {
		if !validRuleName(name) {
			continue
		}
		seen[name] = struct{}{}
		digest := names[name]
		if existing, ok := s.digests[name]; ok && existing == digest {
			continue
		}

		etag := ""
		path := filepath.Join(s.cfg.Dir, name+".shrules")
		if _, statErr := os.Stat(path); statErr == nil {
			etag = digest
		}
		data, newDigest, err := s.fetch(ctx, name, etag)
		if err != nil {
			return changed, err
		}
		if len(data) == 0 {

			s.digests[name] = digest
			continue
		}
		if err := writeFileAtomic(path, data); err != nil {
			return changed, err
		}
		s.digests[name] = newDigest
		changed = true
	}

	entries, err := os.ReadDir(s.cfg.Dir)
	if err == nil {
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".shrules") {
				continue
			}
			name := strings.TrimSuffix(entry.Name(), ".shrules")
			if _, ok := seen[name]; ok {
				continue
			}
			if err := os.Remove(filepath.Join(s.cfg.Dir, entry.Name())); err == nil {
				changed = true
			}
			delete(s.digests, name)
		}
	}

	if changed && s.control != nil {
		if err := s.control.ReloadRules(s.cfg.Dir); err != nil {
			return true, fmt.Errorf("nodeagent: reload rules: %w", err)
		}
	}
	return changed, nil
}

func (s *RulesSync) list(ctx context.Context) (map[string]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.URL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.Secret)
	resp, err := s.cfg.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("nodeagent: list rules: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var payload struct {
		Rules map[string]string `json:"rules"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&payload); err != nil {
		return nil, fmt.Errorf("nodeagent: decode rule list: %w", err)
	}
	if payload.Rules == nil {
		payload.Rules = map[string]string{}
	}
	return payload.Rules, nil
}

func (s *RulesSync) fetch(ctx context.Context, name, digest string) ([]byte, string, error) {
	url := s.cfg.URL + "?name=" + name
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.Secret)
	if digest != "" {
		req.Header.Set("If-None-Match", `"`+digest+`"`)
	}
	resp, err := s.cfg.Client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified {
		return nil, digest, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, "", fmt.Errorf("nodeagent: fetch rule %s: HTTP %d: %s", name, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, "", err
	}
	newDigest := strings.Trim(resp.Header.Get("ETag"), `"`)
	if newDigest == "" {
		if computed, ok := digestForBytes(data); ok {
			newDigest = computed
		} else {
			newDigest = digest
		}
	}
	return data, newDigest, nil
}

func digestForBytes(data []byte) (string, bool) {
	if len(data) == 0 {
		return "", false
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:8]), true
}

func validRuleName(name string) bool {
	if name == "" || len(name) > 128 {
		return false
	}
	if strings.ContainsAny(name, "/\\.") {
		return false
	}
	for _, r := range name {
		if r < 32 {
			return false
		}
	}
	return true
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".rule-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o644); err != nil {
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
