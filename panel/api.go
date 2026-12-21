package panel

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/control"
	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/shrules"
	"github.com/Esteviredzu/shampoore/internal/version"
)

//go:embed static
var staticFS embed.FS

type API struct {
	client   *control.Client
	sup      ServerManager
	logger   *logging.Logger
	token    string
	filter   *geofilter.Filter
	rulesDir string
	limiter  *loginLimiter

	store       *panelstore.Store
	provisioner NodeDeployer
	speed       *userSpeedTracker
	publicURL   string
	deployMu    sync.Mutex
	deploys     map[int64]*deployJob
	pending     map[int64]string
	deploySem   chan struct{}
	nodeLocksMu sync.Mutex
	nodeLocks   map[int64]*sync.Mutex

	readyWG sync.WaitGroup

	nodeHealthEvery  time.Duration
	nodeOnlineWindow time.Duration
	nodeProbeTimeout time.Duration
	nodeProbe        func(context.Context, panelstore.Node) error

	settingsMu   sync.RWMutex
	settings     panelstore.Settings
	caddy        CaddySyncer
	caddyMu      sync.Mutex
	localHosts   []string
	publicListen string

	geoMu          sync.Mutex
	geoClient      *http.Client
	geoUpdateEvery time.Duration

	catalogs *catalogCache

	version   string
	updateCfg updateConfig
	updater   *updater
}

func New(client *control.Client, sup ServerManager, logger *logging.Logger, token string, filter *geofilter.Filter, rulesDir string, opts ...Option) *API {
	a := &API{
		client:           client,
		sup:              sup,
		logger:           logger,
		token:            strings.TrimSpace(token),
		filter:           filter,
		rulesDir:         rulesDir,
		limiter:          newLoginLimiter(),
		deploys:          make(map[int64]*deployJob),
		pending:          make(map[int64]string),
		deploySem:        make(chan struct{}, 2),
		nodeLocks:        make(map[int64]*sync.Mutex),
		nodeHealthEvery:  5 * time.Second,
		nodeOnlineWindow: panelstore.NodeOnlineWindow,
		nodeProbeTimeout: 4 * time.Second,
		speed:            newUserSpeedTracker(),
		settings:         panelstore.DefaultSettings(),
		geoClient:        &http.Client{Timeout: geoDownloadTimeout},
		geoUpdateEvery:   time.Minute,
		catalogs:         newCatalogCache(),
		version:          version.Current(),
	}
	for _, opt := range opts {
		opt(a)
	}
	if strings.TrimSpace(a.updateCfg.CurrentVersion) == "" {
		a.updateCfg.CurrentVersion = a.version
	}
	a.updater = newUpdater(a.updateCfg, a.logger)
	if a.store != nil {
		if settings, err := a.store.GetSettings(context.Background()); err != nil {
			a.logger.Warn("panel: load settings: ", err)
		} else {
			a.settings = settings
		}
	}
	if a.caddy == nil {
		a.caddy = NewLocalCaddy()
	}
	return a
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /api/login", a.login)
	mux.HandleFunc("POST /api/logout", a.logout)

	mux.HandleFunc("GET /api/server/status", a.serverStatus)
	mux.HandleFunc("POST /api/server/start", a.serverStart)
	mux.HandleFunc("POST /api/server/stop", a.serverStop)
	mux.HandleFunc("GET /api/server/logs", a.serverLogs)

	mux.HandleFunc("GET /api/stats", a.stats)
	mux.HandleFunc("GET /api/stats/stream", a.statsStream)
	a.registerSystemRoutes(mux)

	mux.HandleFunc("GET /api/templates", a.templates)

	mux.HandleFunc("GET /api/rules", a.listRules)
	mux.HandleFunc("POST /api/rules/{name}/enable", a.enableRule)
	mux.HandleFunc("POST /api/rules/{name}/disable", a.disableRule)
	mux.HandleFunc("POST /api/rules", a.addRule)
	mux.HandleFunc("PUT /api/rules/{name}", a.updateRule)
	mux.HandleFunc("DELETE /api/rules/{name}", a.deleteRule)
	mux.HandleFunc("POST /api/rules/apply", a.applyRules)

	if a.store != nil {
		a.registerControlPlane(mux)
	}

	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		a.logger.Warn("panel: static dir missing from embed: ", err)
		sub = staticFS
	}
	loginHTML, loginErr := fs.ReadFile(sub, "login.html")
	if loginErr != nil {
		a.logger.Warn("panel: login page missing from embed: ", loginErr)
	}
	mux.HandleFunc("GET /login", func(w http.ResponseWriter, r *http.Request) {
		if loginErr != nil {
			writeErr(w, http.StatusInternalServerError, fmt.Errorf("login page unavailable: %w", loginErr))
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if _, err := w.Write(loginHTML); err != nil {
			log.Printf("panel: write login page: %v", err)
		}
	})
	mux.Handle("/", http.FileServer(http.FS(sub)))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")

		if a.token == "" {
			writeErr(w, http.StatusInternalServerError, fmt.Errorf("panel token is not configured"))
			return
		}

		if isUnsafeMethod(r.Method) && !sameOrigin(r) {
			writeErr(w, http.StatusForbidden, fmt.Errorf("cross-origin request rejected"))
			return
		}

		path := r.URL.Path
		if noStorePath(path) {
			w.Header().Set("Cache-Control", "no-store, max-age=0")
			w.Header().Set("Pragma", "no-cache")
		}
		if path == "/login" || path == "/login.html" || path == "/api/login" {
			mux.ServeHTTP(w, r)
			return
		}

		if a.authorized(r) {
			mux.ServeHTTP(w, r)
			return
		}

		if _, ok := a.credentials(r); ok {
			ip := clientIP(r)
			if blocked, retry := a.limiter.fail(ip); blocked {
				w.Header().Set("Retry-After", retryAfterSeconds(retry))
				writeErr(w, http.StatusTooManyRequests, fmt.Errorf("too many failed authentication attempts"))
				return
			}
		}

		if strings.HasPrefix(path, "/api/") {
			w.Header().Set("WWW-Authenticate", `Bearer realm="shampoore-panel"`)
			writeErr(w, http.StatusUnauthorized, fmt.Errorf("unauthorized"))
			return
		}
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			http.Redirect(w, r, "/login", http.StatusSeeOther)
			return
		}
		writeErr(w, http.StatusUnauthorized, fmt.Errorf("unauthorized"))
	})
}

func noStorePath(path string) bool {
	if strings.HasPrefix(path, "/api/") || path == "/" {
		return true
	}
	switch {
	case strings.HasSuffix(path, ".html"),
		strings.HasSuffix(path, ".js"),
		strings.HasSuffix(path, ".css"),
		strings.HasSuffix(path, ".json"):
		return true
	}
	return false
}

func (a *API) login(w http.ResponseWriter, r *http.Request) {
	if a.token == "" {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("panel token is not configured"))
		return
	}
	ip := clientIP(r)
	if allowed, retry := a.limiter.allow(ip); !allowed {
		w.Header().Set("Retry-After", retryAfterSeconds(retry))
		writeErr(w, http.StatusTooManyRequests, fmt.Errorf("too many failed authentication attempts"))
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	var req struct {
		Token string `json:"token"`
	}
	if strings.HasPrefix(r.Header.Get("Content-Type"), "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err != nil {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("invalid login request: %w", err))
			return
		}
		req.Token = r.PostFormValue("token")
	} else {
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("invalid login request: %w", err))
			return
		}
	}

	req.Token = strings.TrimSpace(req.Token)
	if !tokenEqual(req.Token, a.token) {
		if blocked, retry := a.limiter.fail(ip); blocked {
			w.Header().Set("Retry-After", retryAfterSeconds(retry))
			writeErr(w, http.StatusTooManyRequests, fmt.Errorf("too many failed authentication attempts"))
			return
		}
		a.writeAuthFailure(w)
		return
	}

	a.limiter.reset(ip)
	a.setAuthCookie(w, r)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (a *API) writeAuthFailure(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="shampoore-panel"`)
	writeErr(w, http.StatusUnauthorized, fmt.Errorf("invalid token"))
}

func (a *API) logout(w http.ResponseWriter, _ *http.Request) {
	a.clearAuthCookie(w)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

type ruleView struct {
	geofilter.RuleSet
	ExitNodeIDs []int64 `json:"exit_node_ids"`
}

func (a *API) listRules(w http.ResponseWriter, r *http.Request) {
	if a.filter == nil {
		writeJSON(w, 200, []ruleView{})
		return
	}
	bindings := map[string][]int64{}
	if a.store != nil {
		var err error
		bindings, err = a.store.ListGeoRuleBindings(r.Context())
		if err != nil {
			writeStoreErr(w, err)
			return
		}
	}
	rules := a.filter.Rules()
	out := make([]ruleView, 0, len(rules))
	for _, rule := range rules {
		ids := bindings[rule.Name]
		if ids == nil {
			ids = []int64{}
		}
		out = append(out, ruleView{RuleSet: rule, ExitNodeIDs: ids})
	}
	writeJSON(w, 200, out)
}

func (a *API) enableRule(w http.ResponseWriter, r *http.Request) {
	if a.filter == nil {
		writeErr(w, 400, fmt.Errorf("filter not initialized"))
		return
	}
	name := r.PathValue("name")
	if err := a.filter.SetEnabled(name, true); err != nil {
		writeErr(w, 400, err)
		return
	}

	a.ensureArtifact(r.Context(), name)
	a.reloadLocalServer(r.Context())
	a.redeployGeoRule(r.Context(), name, "rule profile enabled")
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *API) disableRule(w http.ResponseWriter, r *http.Request) {
	if a.filter == nil {
		writeErr(w, 400, fmt.Errorf("filter not initialized"))
		return
	}
	name := r.PathValue("name")
	if err := a.filter.SetEnabled(name, false); err != nil {
		writeErr(w, 400, err)
		return
	}
	a.reloadLocalServer(r.Context())
	a.redeployGeoRule(r.Context(), name, "rule profile disabled")
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *API) applyRules(w http.ResponseWriter, _ *http.Request) {
	if !a.sup.IsRunning() {
		writeJSON(w, 200, map[string]any{"ok": true, "restarted": false})
		return
	}

	if a.client != nil {
		if err := a.client.ReloadRules(a.rulesDir); err == nil {
			writeJSON(w, 200, map[string]any{"ok": true, "restarted": false, "reloaded": true})
			return
		}
	}
	if err := a.sup.Stop(); err != nil {
		writeErr(w, 500, err)
		return
	}
	if err := a.sup.Start(); err != nil {
		writeErr(w, 500, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "restarted": true})
}

func (a *API) serverStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]any{"running": a.sup.IsRunning()})
}

func (a *API) serverStart(w http.ResponseWriter, _ *http.Request) {
	if err := a.sup.Start(); err != nil {
		writeErr(w, 500, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *API) serverStop(w http.ResponseWriter, _ *http.Request) {
	if err := a.sup.Stop(); err != nil {
		writeErr(w, 500, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *API) serverLogs(w http.ResponseWriter, r *http.Request) {
	limit := 200
	if q := r.URL.Query().Get("limit"); q != "" {
		if n, err := strconv.Atoi(q); err == nil && n > 0 {
			limit = n
		}
	}
	lines := a.sup.Logs(limit)
	writeJSON(w, 200, map[string]any{"lines": lines})
}

func (a *API) stats(w http.ResponseWriter, _ *http.Request) {
	if !a.sup.IsRunning() {
		writeJSON(w, 200, map[string]any{
			"running": false,
			"entries": []any{},
			"ts":      time.Now().UnixMilli(),
		})
		return
	}
	entries, err := a.client.Stats()
	if err != nil {
		writeControlErr(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{
		"running": true,
		"entries": entries,
		"ts":      time.Now().UnixMilli(),
	})
}

func (a *API) statsStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "sse unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	ctx := r.Context()

	send := func() {
		var payload any
		if a.sup.IsRunning() {
			entries, err := a.client.Stats()
			if err == nil {
				payload = map[string]any{
					"running": true,
					"entries": entries,
					"ts":      time.Now().UnixMilli(),
				}
			} else {
				payload = map[string]any{
					"running": false,
					"error":   err.Error(),
					"ts":      time.Now().UnixMilli(),
				}
			}
		} else {
			payload = map[string]any{
				"running": false,
				"entries": []any{},
				"ts":      time.Now().UnixMilli(),
			}
		}
		data, err := json.Marshal(payload)
		if err != nil {
			a.logger.Warn("panel: stats stream marshal: ", err)
			return
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return
		}
		flusher.Flush()
	}

	send()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			send()
		}
	}
}

func (a *API) templates(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, LoadTemplateCatalog())
}

func sanitizeName(name string) string {
	name = strings.Map(func(r rune) rune {
		if r < 32 || r == '/' || r == '\\' || r == ':' || r == '*' ||
			r == '?' || r == '"' || r == '<' || r == '>' || r == '|' {
			return '_'
		}
		return r
	}, name)
	name = strings.TrimSpace(name)
	if name == "" || name == "." || name == ".." {
		return "config"
	}
	return name
}

func writeControlErr(w http.ResponseWriter, err error) {
	if strings.Contains(err.Error(), "connect") {
		writeErr(w, 503, fmt.Errorf("server offline: %w", err))
		return
	}
	writeErr(w, 400, err)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("panel: write response: %v", err)
	}
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]any{"error": err.Error()})
}

func (a *API) addRule(w http.ResponseWriter, r *http.Request) {
	if a.rulesDir == "" {
		writeErr(w, 400, fmt.Errorf("rules dir not set"))
		return
	}
	var req struct {
		Name string `json:"name"`

		Text string `json:"text"`

		Lines []string `json:"lines"`

		CIDRs       []string `json:"cidrs"`
		ExitNodeIDs []int64  `json:"exit_node_ids"`
	}
	if err := decodeBody(w, r, &req, 16<<20); err != nil {
		writeErr(w, 400, err)
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		writeErr(w, 400, fmt.Errorf("name is required"))
		return
	}
	if a.store != nil {
		if err := a.store.ValidateExitNodeIDs(r.Context(), req.ExitNodeIDs); err != nil {
			writeStoreErr(w, err)
			return
		}
	}
	safe := sanitizeName(req.Name)
	path := filepath.Join(a.rulesDir, safe+".txt")

	cleanBase := filepath.Clean(a.rulesDir) + string(os.PathSeparator)
	cleanPath := filepath.Clean(path)
	if !strings.HasPrefix(cleanPath, cleanBase) {
		writeErr(w, 400, fmt.Errorf("invalid name"))
		return
	}

	previousExitIDs := []int64{}
	_, statErr := os.Stat(cleanPath)
	existed := statErr == nil
	if a.store != nil {
		previousExitIDs = a.geoRuleExitIDs(r.Context(), safe)
	}

	contentStr := ruleTextFromRequest(req.Text, req.Lines, req.CIDRs)

	if _, err := shrules.Parse(contentStr); err != nil {
		writeErr(w, 400, err)
		return
	}
	a.geoMu.Lock()
	defer a.geoMu.Unlock()
	if err := writeFile0600(cleanPath, []byte(contentStr)); err != nil {
		writeErr(w, 500, err)
		return
	}

	action := shrules.ActionBlock
	if a.filter != nil {
		action = a.filter.Action()
	}
	compiled, digest, compileErr := a.compileRule(r.Context(), safe, strings.Split(strings.TrimSpace(contentStr), "\n"), action)
	if compileErr != nil {
		if a.logger != nil {
			a.logger.Warn("panel: compile rule "+safe+": ", compileErr)
		}
		removeArtifact(a.rulesDir, safe)
	} else {
		a.catalogs.mu.Lock()
		a.catalogs.artifacts[safe] = compiledArtifact{data: compiled, digest: digest, at: time.Now()}
		a.catalogs.mu.Unlock()
	}
	exitNodeIDs := []int64{}
	if a.store != nil {
		ids, err := a.store.SetGeoRuleNodes(r.Context(), safe, req.ExitNodeIDs)
		if err != nil {
			writeStoreErr(w, err)
			return
		}
		exitNodeIDs = ids
	}
	affected := exitNodeIDs
	if existed {
		affected = mergeGeoRuleExitIDs(previousExitIDs, exitNodeIDs)
	}
	a.reloadGeoRules(r.Context(), affected)
	out := map[string]any{"ok": true, "exit_node_ids": exitNodeIDs}
	if compileErr != nil {
		out["compile_error"] = compileErr.Error()
	} else {
		out["artifact_bytes"] = len(compiled)
		out["artifact_digest"] = digest
	}
	writeJSON(w, 201, out)
}

func ruleTextFromRequest(text string, lines, cidrs []string) string {
	if trimmed := shrules.TrimBOM(text); strings.TrimSpace(trimmed) != "" {
		return strings.TrimRight(trimmed, "\n") + "\n"
	}
	if len(lines) > 0 {
		return strings.Join(lines, "\n") + "\n"
	}
	return strings.Join(cidrs, "\n")
}

func (a *API) deleteRule(w http.ResponseWriter, r *http.Request) {
	if a.rulesDir == "" {
		writeErr(w, 400, fmt.Errorf("rules dir not set"))
		return
	}
	name := r.PathValue("name")
	safe := sanitizeName(name)
	a.geoMu.Lock()
	defer a.geoMu.Unlock()

	var previousExitIDs []int64
	if a.store != nil {
		ids, err := a.store.GeoRuleNodes(r.Context(), safe)
		if err != nil {
			writeStoreErr(w, err)
			return
		}
		previousExitIDs = ids
	}
	for _, ext := range []string{".txt", ".json", ".shrules"} {
		path := filepath.Join(a.rulesDir, safe+ext)
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			writeErr(w, 500, err)
			return
		}
	}
	a.catalogs.forget(safe)
	if a.store != nil {
		if err := a.store.DeleteGeoRuleSource(r.Context(), safe); err != nil {
			writeStoreErr(w, err)
			return
		}
	}
	a.reloadGeoRules(r.Context(), previousExitIDs)
	writeJSON(w, 200, map[string]any{"ok": true})
}
