package panel

import (
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/control"
	"github.com/Esteviredzu/shampoore/internal/logging"
)

func init() {
	err := app.RegisterDescriptor(app.Descriptor{
		Kind: "paneltest",
		Build: func(context.Context, *app.Settings, string, logging.ContextLogger, app.Values) (*app.BuildResult, error) {
			return &app.BuildResult{}, nil
		},
	})
	if err != nil {
		panic(err)
	}
}

type fakeManager struct {
	mu       sync.Mutex
	running  bool
	started  int
	stopped  int
	shutdown int
}

func (f *fakeManager) IsRunning() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.running
}

func (f *fakeManager) Start() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.running = true
	f.started++
	return nil
}

func (f *fakeManager) Stop() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.running = false
	f.stopped++
	return nil
}

func (f *fakeManager) Logs(int) []string { return nil }

func (f *fakeManager) counters() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.started, f.stopped
}

func newTestAPI(t *testing.T, token string) (*API, *fakeManager, string) {
	t.Helper()
	dir := t.TempDir()
	sup := &fakeManager{}
	api := New(control.NewClient(filepath.Join(dir, "control.sock")), sup, logging.New("panel-test", false), token, nil, "")
	return api, sup, dir
}

func perform(h http.Handler, method, target string, body string, mutate func(*http.Request)) *httptest.ResponseRecorder {
	var reader *strings.Reader
	if body == "" {
		reader = strings.NewReader("")
	} else {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if mutate != nil {
		mutate(req)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestEnsureToken(t *testing.T) {
	token, err := EnsureToken("")
	if err != nil {
		t.Fatal(err)
	}
	if len(token) != 64 {
		t.Fatalf("token length = %d, want 64", len(token))
	}
	raw, err := hex.DecodeString(token)
	if err != nil || len(raw) != 32 {
		t.Fatalf("token is not 32-byte hex: %v (%d bytes)", err, len(raw))
	}

	other, err := EnsureToken("")
	if err != nil {
		t.Fatal(err)
	}
	if other == token {
		t.Fatal("generated tokens must be unique")
	}

	if got, err := EnsureToken("provided"); err != nil || got != "provided" {
		t.Fatalf("EnsureToken(provided) = %q, %v", got, err)
	}
}

func TestHandlerRequiresAuth(t *testing.T) {
	api, _, _ := newTestAPI(t, "secret")
	h := api.Handler()

	if rec := perform(h, http.MethodGet, "/api/templates", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/templates without auth = %d, want 401", rec.Code)
	}
	if rec := perform(h, http.MethodGet, "/api/users", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/users without auth = %d, want 401", rec.Code)
	}
	if rec := perform(h, http.MethodPost, "/api/server/stop", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /api/server/stop without auth = %d, want 401", rec.Code)
	}

	rec := perform(h, http.MethodGet, "/", "", nil)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
		t.Fatalf("GET / without auth = %d Location=%q, want 303 /login", rec.Code, rec.Header().Get("Location"))
	}
	if rec := perform(h, http.MethodGet, "/app.js", "", nil); rec.Code != http.StatusSeeOther {
		t.Fatalf("GET /app.js without auth = %d, want 303", rec.Code)
	}

	if rec := perform(h, http.MethodGet, "/login", "", nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Shampoore Panel") {
		t.Fatalf("GET /login = %d body=%q", rec.Code, rec.Body.String())
	}
	if rec := perform(h, http.MethodGet, "/login.html", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("GET /login.html = %d, want 200", rec.Code)
	}

	if rec := perform(h, http.MethodGet, "/api/templates?token=secret", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("query token accepted: %d", rec.Code)
	}
	if rec := perform(h, http.MethodGet, "/api/templates", "", func(r *http.Request) {
		r.Header.Set("X-Panel-Token", "secret")
	}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("X-Panel-Token accepted: %d", rec.Code)
	}

	if rec := perform(h, http.MethodGet, "/api/templates", "", func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer secret")
	}); rec.Code != http.StatusOK {
		t.Fatalf("bearer auth = %d, want 200", rec.Code)
	}
	if rec := perform(h, http.MethodGet, "/", "", func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer secret")
	}); rec.Code != http.StatusOK {
		t.Fatalf("authenticated static = %d, want 200", rec.Code)
	}
}

func TestHandlerRejectsEmptyToken(t *testing.T) {
	api, _, _ := newTestAPI(t, "")
	h := api.Handler()
	if rec := perform(h, http.MethodGet, "/api/templates", "", func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer ")
	}); rec.Code != http.StatusInternalServerError {
		t.Fatalf("empty panel token = %d, want 500", rec.Code)
	}
}

func TestLoginSetsHttpOnlyCookie(t *testing.T) {
	api, _, _ := newTestAPI(t, "secret")
	h := api.Handler()

	if rec := perform(h, http.MethodPost, "/api/login", `{"token":"wrong"}`, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token = %d, want 401", rec.Code)
	}

	rec := perform(h, http.MethodPost, "/api/login", `{"token":"secret"}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("login = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("cookies = %d, want 1", len(cookies))
	}
	cookie := cookies[0]
	if cookie.Name != authCookieName || cookie.Value != "secret" {
		t.Fatalf("unexpected cookie %q=%q", cookie.Name, cookie.Value)
	}
	if !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode || cookie.Path != "/" {
		t.Fatalf("cookie flags: HttpOnly=%v SameSite=%v Path=%q", cookie.HttpOnly, cookie.SameSite, cookie.Path)
	}

	if rec := perform(h, http.MethodGet, "/api/templates", "", func(r *http.Request) {
		r.AddCookie(&http.Cookie{Name: authCookieName, Value: "secret"})
	}); rec.Code != http.StatusOK {
		t.Fatalf("cookie auth = %d, want 200", rec.Code)
	}
}

func TestLoginRateLimit(t *testing.T) {
	api, _, _ := newTestAPI(t, "secret")
	h := api.Handler()

	blocked := false
	for i := 0; i < loginMaxFailures+2; i++ {
		rec := perform(h, http.MethodPost, "/api/login", `{"token":"wrong"}`, nil)
		if rec.Code == http.StatusTooManyRequests {
			blocked = true
			if rec.Header().Get("Retry-After") == "" {
				t.Fatal("429 response without Retry-After")
			}
			break
		}
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401 or 429", i, rec.Code)
		}
	}
	if !blocked {
		t.Fatal("limiter did not block failed attempts")
	}
	if rec := perform(h, http.MethodPost, "/api/login", `{"token":"secret"}`, nil); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("blocked login = %d, want 429", rec.Code)
	}
}
