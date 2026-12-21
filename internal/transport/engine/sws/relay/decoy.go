package relay

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
)

func (s *Server) SetDecoyDir(dir string) {
	s.decoyMu.Lock()
	s.decoyDir = strings.TrimSpace(dir)
	guardDir := s.decoyDir
	if info, err := os.Stat(filepath.Join(guardDir, "index.html")); err != nil || info.IsDir() {
		guardDir = ""
	}
	s.guard = stealth.NewServerGuard(stealth.ServerGuardConfig{
		DecoyDir:       guardDir,
		HiddenPaths:    []string{shapePath},
		AllowedMethods: []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions},
	})
	s.decoyMu.Unlock()
	s.reloadShape()
}

func (s *Server) DecoyDir() string {
	s.decoyMu.Lock()
	defer s.decoyMu.Unlock()
	return s.decoyDir
}

func (s *Server) hasDecoySite() bool {
	dir := s.DecoyDir()
	if dir == "" {
		return false
	}
	info, err := os.Stat(filepath.Join(dir, "index.html"))
	return err == nil && !info.IsDir()
}

func (s *Server) serveDecoy(w http.ResponseWriter, r *http.Request) {
	s.decoyMu.Lock()
	guard := s.guard
	s.decoyMu.Unlock()
	if guard != nil {
		if s.hasDecoySite() && r != nil && r.Method != http.MethodGet && r.Method != http.MethodHead {
			guard.ServeDecoy(w, r, http.StatusMethodNotAllowed)
			return
		}

		if r != nil && r.URL != nil && strings.TrimSuffix(r.URL.Path, "/") == shapePath {
			guard.ServeDecoy(w, r, http.StatusNotFound)
			return
		}
		guard.ServeDecoy(w, r, http.StatusNotFound)
		return
	}
	http.NotFound(w, r)
}
