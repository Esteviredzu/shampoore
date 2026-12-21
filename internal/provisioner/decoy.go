package provisioner

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
)

const (
	decoyDownloadTimeout = 20 * time.Second
	decoyMaxArchiveSize  = 15 << 20
	decoyMaxExtracted    = 64 << 20

	decoyPlaceholder = "decoy/.keep"

	decoyExtractPrefix = "decoy/"
)

func decoyRepoURL(kind string, raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	key := "decoy_repo_url"
	if descriptor, ok := app.DescriptorFor(kind); ok {
		if field, ok := descriptor.FieldByRole(app.RoleDecoyRepo); ok && field.Key != "" {
			key = field.Key
		}
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return ""
	}
	value, _ := obj[key].(string)
	return strings.TrimSpace(value)
}

func (p *Provisioner) decoyFiles(ctx context.Context, node panelstore.Node, routes []panelstore.Route, nodes []panelstore.Node) ([]File, error) {
	if !node.IsRelay {
		return nil, nil
	}
	instances, err := routeplan.RelayInstances(node, routes, nodes, false)
	if err != nil {
		return nil, err
	}
	routesByID := make(map[int64]panelstore.Route, len(routes))
	for _, route := range routes {
		routesByID[route.ID] = route
	}
	files := make([]File, 0, len(instances))
	for _, instance := range instances {
		descriptor, ok := app.DescriptorFor(instance.Kind)
		if !ok || !descriptor.SupportsDecoy() {
			continue
		}
		repoURL := decoyRepoURL(instance.Kind, instanceTransport(instance, routesByID))
		prefix := decoyExtractPrefix + instance.ServiceName + "/"
		if repoURL == "" {

			if embedded := builtinDecoyFiles(descriptor, prefix); len(embedded) > 0 {
				files = append(files, embedded...)
				continue
			}
			files = append(files, File{Name: prefix + ".keep", Mode: 0o644})
			continue
		}
		data, err := downloadDecoySite(ctx, p.opts.HTTPClient, repoURL)
		if err != nil {
			return nil, err
		}
		extracted, err := extractDecoySite(data)
		if err != nil {
			return nil, err
		}
		for _, file := range extracted {
			file.Name = prefix + strings.TrimPrefix(file.Name, decoyExtractPrefix)
			files = append(files, file)
		}
	}
	return files, nil
}

func instanceTransport(instance routeplan.RelayInstance, routesByID map[int64]panelstore.Route) json.RawMessage {
	route, ok := routesByID[instance.RouteID]
	if !ok {
		return nil
	}
	if len(route.SubRouteIDs) == 0 && len(route.Transports) == 0 {
		return route.Transport
	}
	subflows := routeplan.Subflows(route, routesByID)
	if instance.SubflowIndex >= 0 && instance.SubflowIndex < len(subflows) {
		return subflows[instance.SubflowIndex].Transport
	}
	return nil
}

func decoyArchiveURLs(repoURL string) ([]string, error) {
	repoURL = strings.TrimSpace(repoURL)
	if repoURL == "" {
		return nil, errors.New("provisioner: decoy repo URL is empty")
	}
	parsed, err := url.Parse(repoURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("provisioner: invalid decoy repo URL %q", repoURL)
	}
	if strings.HasSuffix(strings.ToLower(parsed.Path), ".zip") {
		return []string{parsed.String()}, nil
	}
	base := strings.TrimSuffix(parsed.Path, "/")
	urls := make([]string, 0, 2)
	for _, branch := range []string{"main", "master"} {
		next := *parsed
		next.Path = base + "/archive/refs/heads/" + branch + ".zip"
		urls = append(urls, next.String())
	}
	return urls, nil
}

func downloadDecoySite(ctx context.Context, client *http.Client, repoURL string) ([]byte, error) {
	urls, err := decoyArchiveURLs(repoURL)
	if err != nil {
		return nil, err
	}
	if client == nil {
		client = &http.Client{Timeout: decoyDownloadTimeout}
	}
	ctx, cancel := context.WithTimeout(ctx, decoyDownloadTimeout)
	defer cancel()

	var lastErr error
	for _, archiveURL := range urls {
		data, status, err := fetchDecoyArchive(ctx, client, archiveURL)
		if err != nil {
			return nil, err
		}
		switch status {
		case http.StatusOK:
			return data, nil
		case http.StatusNotFound:
			lastErr = fmt.Errorf("provisioner: decoy archive %s not found", archiveURL)
		default:
			return nil, fmt.Errorf("provisioner: download decoy archive %s: status %d", archiveURL, status)
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("provisioner: decoy archive for %q not found", repoURL)
	}
	return nil, lastErr
}

func fetchDecoyArchive(ctx context.Context, client *http.Client, archiveURL string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, archiveURL, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("provisioner: build decoy request: %w", err)
	}
	req.Header.Set("User-Agent", "shampoore-panel")
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("provisioner: download decoy archive: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.CopyN(io.Discard, resp.Body, 1<<10)
		return nil, resp.StatusCode, nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, decoyMaxArchiveSize+1))
	if err != nil {
		return nil, 0, fmt.Errorf("provisioner: read decoy archive: %w", err)
	}
	if len(data) > decoyMaxArchiveSize {
		return nil, 0, fmt.Errorf("provisioner: decoy archive exceeds %d bytes", decoyMaxArchiveSize)
	}
	return data, http.StatusOK, nil
}

func extractDecoySite(data []byte) ([]File, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("provisioner: open decoy archive: %w", err)
	}
	files := make([]File, 0, len(zr.File))
	hasIndex := false
	total := 0
	for _, entry := range zr.File {
		if !entry.FileInfo().Mode().IsRegular() {
			continue
		}
		name := path.Clean(strings.TrimPrefix(entry.Name, "./"))
		if name == "." || name == ".." || strings.HasPrefix(name, "/") || strings.HasPrefix(name, "../") {
			return nil, fmt.Errorf("provisioner: decoy archive entry %q escapes the archive root", entry.Name)
		}
		first, rel, found := strings.Cut(name, "/")
		if !found || first == "" || rel == "" {

			continue
		}
		if err := validateArchiveName(rel); err != nil {
			return nil, fmt.Errorf("provisioner: decoy archive entry %q: %w", entry.Name, err)
		}
		rc, err := entry.Open()
		if err != nil {
			return nil, fmt.Errorf("provisioner: open decoy archive entry %q: %w", entry.Name, err)
		}
		payload, readErr := io.ReadAll(io.LimitReader(rc, int64(decoyMaxExtracted-total)+1))
		closeErr := rc.Close()
		if readErr != nil {
			return nil, fmt.Errorf("provisioner: read decoy archive entry %q: %w", entry.Name, readErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("provisioner: close decoy archive entry %q: %w", entry.Name, closeErr)
		}
		total += len(payload)
		if total > decoyMaxExtracted {
			return nil, fmt.Errorf("provisioner: decoy archive expands beyond %d bytes", decoyMaxExtracted)
		}
		if rel == "index.html" {
			hasIndex = true
		}
		files = append(files, File{Name: decoyExtractPrefix + rel, Mode: 0o644, Data: payload})
	}
	if !hasIndex {
		return nil, errors.New("provisioner: decoy archive has no index.html in its root folder")
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	return files, nil
}

func builtinDecoyFiles(descriptor app.Descriptor, prefix string) []File {
	if descriptor.Caps.Relay == nil {
		return nil
	}
	provider, ok := descriptor.Caps.Relay.(capability.DecoyProvider)
	if !ok {
		return nil
	}
	site := provider.DefaultDecoy()
	if site == nil {
		return nil
	}
	var files []File
	walkErr := fs.WalkDir(site, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		data, readErr := fs.ReadFile(site, name)
		if readErr != nil {
			return readErr
		}
		files = append(files, File{Name: prefix + filepath.ToSlash(name), Mode: 0o644, Data: data})
		return nil
	})
	if walkErr != nil {
		return nil
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	return files
}
