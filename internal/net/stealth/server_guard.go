package stealth

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"mime"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

var ErrDecoy = errors.New("stealth: serve decoy response")

type ServerGuardConfig struct {
	DecoyDir          string
	DefaultHTML       string
	AllowedMethods    []string
	StaticModTime     time.Time
	FallbackHandler   http.Handler
	NormalizeTimingMs int
	TimingJitterMs    int
	StripHeaders      []string
	UpgradePaths      []string

	HiddenPaths []string
}

type ServerGuard struct {
	cfg     ServerGuardConfig
	modTime time.Time
	allowed map[string]struct{}
	strip   map[string]struct{}
	upgrade map[string]struct{}
	hidden  map[string]struct{}
}

func NewServerGuard(cfg ServerGuardConfig) *ServerGuard {
	if cfg.DefaultHTML == "" {
		cfg.DefaultHTML = defaultGuardHTML
	}
	if cfg.StaticModTime.IsZero() {

		cfg.StaticModTime = time.Now().UTC().Truncate(time.Second)
	}
	if len(cfg.AllowedMethods) == 0 {
		cfg.AllowedMethods = []string{http.MethodGet, http.MethodHead}
	}
	g := &ServerGuard{
		cfg:     cfg,
		modTime: cfg.StaticModTime.UTC().Truncate(time.Second),
		allowed: make(map[string]struct{}, len(cfg.AllowedMethods)),
		strip: map[string]struct{}{
			"Server":            {},
			"X-Powered-By":      {},
			"X-Accel-Buffering": {},
		},
		upgrade: make(map[string]struct{}, len(cfg.UpgradePaths)),
		hidden:  make(map[string]struct{}, len(cfg.HiddenPaths)),
	}
	for _, method := range cfg.AllowedMethods {
		g.allowed[strings.ToUpper(strings.TrimSpace(method))] = struct{}{}
	}
	for _, header := range cfg.StripHeaders {
		g.strip[http.CanonicalHeaderKey(strings.TrimSpace(header))] = struct{}{}
	}
	for _, hidden := range cfg.HiddenPaths {
		if hidden = strings.TrimSpace(hidden); hidden != "" {
			g.hidden[hidden] = struct{}{}
		}
	}
	for _, route := range cfg.UpgradePaths {
		g.upgrade[route] = struct{}{}
	}
	return g
}

func (g *ServerGuard) WSUpgradeError(w http.ResponseWriter, r *http.Request, status int, _ error) {
	if g == nil {
		http.Error(w, http.StatusText(status), status)
		return
	}
	g.serveDecoy(w, r, http.StatusNotFound, false)
}

func (g *ServerGuard) Wrap(next http.Handler) http.Handler {
	if next == nil {
		next = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if g == nil {
			next.ServeHTTP(w, r)
			return
		}
		if !g.methodAllowed(r.Method) {
			g.serveDecoy(w, r, http.StatusMethodNotAllowed, false)
			return
		}
		if _, isUpgradePath := g.upgrade[r.URL.Path]; isUpgradePath && !websocket.IsWebSocketUpgrade(r) {
			g.serveDecoy(w, r, http.StatusNotFound, false)
			return
		}
		if _, isUpgradePath := g.upgrade[r.URL.Path]; isUpgradePath {

			next.ServeHTTP(w, r)
			return
		}
		wrapped := &guardResponseWriter{ResponseWriter: w, guard: g, header: make(http.Header), limit: 1 << 20}
		next.ServeHTTP(wrapped, r)
		wrapped.finish(r)
	})
}

func (g *ServerGuard) isHidden(r *http.Request) bool {
	if g == nil || len(g.hidden) == 0 || r == nil || r.URL == nil {
		return false
	}
	clean := path.Clean("/" + r.URL.Path)
	_, ok := g.hidden[clean]
	return ok
}

func (g *ServerGuard) methodAllowed(method string) bool {
	_, ok := g.allowed[strings.ToUpper(method)]
	return ok
}

func (g *ServerGuard) ServeDecoy(w http.ResponseWriter, r *http.Request, status int) {
	g.serveDecoy(w, r, status, false)
}

func (g *ServerGuard) serveDecoy(w http.ResponseWriter, r *http.Request, status int, allowFallback bool) {
	if g == nil {
		http.NotFound(w, r)
		return
	}
	if allowFallback && g.cfg.FallbackHandler != nil && status == http.StatusNotFound && r != nil {
		g.cfg.FallbackHandler.ServeHTTP(&stripResponseWriter{ResponseWriter: w, strip: g.strip}, r)
		return
	}
	start := time.Now()
	if status == 0 {
		status = http.StatusNotFound
	}
	if r != nil && !g.methodAllowed(r.Method) {
		w.Header().Set("Allow", strings.Join(g.cfg.AllowedMethods, ", "))
		status = http.StatusMethodNotAllowed
	}

	name, body, modTime, err := g.decoyAsset(r)
	if err != nil || g.isHidden(r) {
		name, body, modTime = "404.html", []byte(g.cfg.DefaultHTML), g.modTime
	} else if status == http.StatusNotFound {
		status = http.StatusOK
	}
	if wantsJSON(r) {
		name = "404.json"
		body, _ = json.Marshal(map[string]string{"error": "not_found"})
		modTime = g.modTime
	}
	writeGuardDecoy(w, r, name, body, modTime, status)
	g.equalizeDelay(r, start)
}

func (g *ServerGuard) decoyAsset(r *http.Request) (string, []byte, time.Time, error) {
	if strings.TrimSpace(g.cfg.DecoyDir) == "" || r == nil || r.URL == nil {
		return "", nil, time.Time{}, os.ErrNotExist
	}
	for _, segment := range strings.Split(strings.ReplaceAll(r.URL.Path, `\`, "/"), "/") {
		if segment == ".." {
			return "", nil, time.Time{}, os.ErrNotExist
		}
	}
	clean := path.Clean("/" + r.URL.Path)
	if strings.Contains(clean, "..") || strings.Contains(clean, `\`) {
		return "", nil, time.Time{}, os.ErrNotExist
	}
	name := strings.TrimPrefix(clean, "/")
	if name == "" || name == "." {
		name = "index.html"
	}
	root := filepath.Clean(g.cfg.DecoyDir)
	full := filepath.Join(root, filepath.FromSlash(name))
	if !withinRoot(root, full) {
		return "", nil, time.Time{}, os.ErrNotExist
	}
	if data, modTime, err := readDecoyFile(full); err == nil {
		return name, data, modTime, nil
	}
	if path.Ext(name) == "" {
		if data, modTime, err := readDecoyFile(filepath.Join(root, "index.html")); err == nil {
			return "index.html", data, modTime, nil
		}
	}
	return "", nil, time.Time{}, os.ErrNotExist
}

func readDecoyFile(filename string) ([]byte, time.Time, error) {
	info, err := os.Stat(filename)
	if err != nil || info.IsDir() || info.Size() > 4<<20 {
		if err == nil {
			err = os.ErrNotExist
		}
		return nil, time.Time{}, err
	}
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, time.Time{}, err
	}
	return data, info.ModTime(), nil
}

func withinRoot(root, candidate string) bool {
	rel, err := filepath.Rel(root, candidate)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func writeGuardDecoy(w http.ResponseWriter, r *http.Request, name string, body []byte, modTime time.Time, status int) {
	contentType := mime.TypeByExtension(path.Ext(name))
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	if strings.HasSuffix(name, ".html") {
		contentType = "text/html; charset=utf-8"
	} else if strings.HasSuffix(name, ".json") {
		contentType = "application/json; charset=utf-8"
	}
	etag := makeETag(body)
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "public, max-age=300")
	w.Header().Set("ETag", etag)
	w.Header().Set("Last-Modified", modTime.UTC().Format(http.TimeFormat))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	stripHeaders(w.Header(), map[string]struct{}{"Server": {}, "X-Powered-By": {}})
	if hasIfNoneMatch(r) {
		if matchesETag(r, etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	} else if notModifiedSince(r, modTime) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.WriteHeader(status)
	if r != nil && r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

func hasIfNoneMatch(r *http.Request) bool {
	return r != nil && r.Header.Get("If-None-Match") != ""
}

func makeETag(body []byte) string {
	sum := sha256.Sum256(body)
	return `"` + hex.EncodeToString(sum[:8]) + `"`
}

func matchesETag(r *http.Request, etag string) bool {
	if r == nil {
		return false
	}
	for _, candidate := range strings.Split(r.Header.Get("If-None-Match"), ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" || candidate == etag {
			return true
		}
	}
	return false
}

func notModifiedSince(r *http.Request, modTime time.Time) bool {
	if r == nil || modTime.IsZero() {
		return false
	}
	date, err := http.ParseTime(r.Header.Get("If-Modified-Since"))
	return err == nil && !modTime.Truncate(time.Second).After(date)
}

func wantsJSON(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	return strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/api" || strings.Contains(strings.ToLower(r.Header.Get("Accept")), "application/json")
}

func (g *ServerGuard) equalizeDelay(r *http.Request, start time.Time) {
	if g.cfg.NormalizeTimingMs <= 0 {
		return
	}
	base := time.Duration(g.cfg.NormalizeTimingMs) * time.Millisecond
	spread := time.Duration(g.cfg.TimingJitterMs) * time.Millisecond
	delay := base
	if spread > 0 {
		delay += time.Duration(randomIndex(int(spread) + 1))
	}
	remaining := delay - time.Since(start)
	if remaining <= 0 {
		return
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	if r == nil {
		<-timer.C
		return
	}
	select {
	case <-r.Context().Done():
	case <-timer.C:
	}
}

type guardResponseWriter struct {
	http.ResponseWriter
	guard     *ServerGuard
	header    http.Header
	status    int
	body      bytes.Buffer
	limit     int
	committed bool
}

type stripResponseWriter struct {
	http.ResponseWriter
	strip map[string]struct{}
}

func (w *stripResponseWriter) WriteHeader(status int) {
	stripHeaders(w.ResponseWriter.Header(), w.strip)
	w.ResponseWriter.WriteHeader(status)
}

func (w *stripResponseWriter) Write(data []byte) (int, error) {
	stripHeaders(w.ResponseWriter.Header(), w.strip)
	return w.ResponseWriter.Write(data)
}

func (w *stripResponseWriter) Flush() {
	stripHeaders(w.ResponseWriter.Header(), w.strip)
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *stripResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	return hijacker.Hijack()
}

func (w *stripResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *guardResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *guardResponseWriter) Header() http.Header { return w.header }

func (w *guardResponseWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *guardResponseWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	if !w.committed && w.body.Len()+len(data) <= w.limit {
		return w.body.Write(data)
	}
	if !w.committed && isDecoyStatus(w.status) {
		return len(data), nil
	}
	if err := w.commit(); err != nil {
		return 0, err
	}
	return w.ResponseWriter.Write(data)
}

func (w *guardResponseWriter) commit() error {
	if w.committed {
		return nil
	}
	copyHeader(w.ResponseWriter.Header(), w.header)
	stripHeaders(w.ResponseWriter.Header(), w.guard.strip)
	status := w.status
	if status == 0 {
		status = http.StatusOK
	}
	w.ResponseWriter.WriteHeader(status)
	w.committed = true
	if w.body.Len() > 0 {
		_, err := w.ResponseWriter.Write(w.body.Bytes())
		w.body.Reset()
		return err
	}
	return nil
}

func (w *guardResponseWriter) Flush() {
	if err := w.commit(); err != nil {
		return
	}
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *guardResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if err := w.commit(); err != nil {
		return nil, nil, err
	}
	hijacker, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	return hijacker.Hijack()
}

func (w *guardResponseWriter) finish(r *http.Request) {
	if w.committed {
		return
	}
	status := w.status
	if status == 0 {
		status = http.StatusOK
	}
	if isDecoyStatus(status) {
		clearHeader(w.ResponseWriter.Header())
		w.guard.serveDecoy(w.ResponseWriter, r, http.StatusNotFound, true)
		return
	}
	_ = w.commit()
}

func isDecoyStatus(status int) bool {
	switch status {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden,
		http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusConflict,
		http.StatusRequestEntityTooLarge, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable:
		return true
	default:
		return false
	}
}

func copyHeader(dst, src http.Header) {
	clearHeader(dst)
	for key, values := range src {
		dst[key] = append([]string(nil), values...)
	}
}

func clearHeader(header http.Header) {
	for key := range header {
		delete(header, key)
	}
}

func stripHeaders(header http.Header, names map[string]struct{}) {
	keys := make([]string, 0, len(names))
	for name := range names {
		keys = append(keys, name)
	}
	sort.Strings(keys)
	for _, name := range keys {
		header.Del(name)
	}
}

const defaultGuardHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Page not found</title></head>
<body><main><h1>Page not found</h1><p>The page you requested does not exist.</p></main></body></html>`
