package panel

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/shrules"
)

func (a *API) nodeRules(w http.ResponseWriter, r *http.Request) {
	if a.store == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("multiuser storage is not configured"))
		return
	}
	secret := nodeSecret(r)
	if secret == "" {
		w.Header().Set("WWW-Authenticate", `Bearer realm="api"`)
		writeErr(w, http.StatusUnauthorized, fmt.Errorf("node secret is required"))
		return
	}
	node, err := a.store.FindNodeBySecret(r.Context(), secret)
	if err != nil {
		if errors.Is(err, panelstore.ErrNotFound) {
			writeErr(w, http.StatusUnauthorized, fmt.Errorf("invalid node secret"))
		} else {
			a.writePublicServerError(w, err)
		}
		return
	}

	name := strings.TrimSpace(r.URL.Query().Get("name"))
	etag := strings.Trim(strings.TrimSpace(r.Header.Get("If-None-Match")), `"`)

	if name == "" {

		artifacts, err := a.compiledRulesForNode(r.Context(), node)
		if err != nil {
			a.writePublicServerError(w, err)
			return
		}
		out := make(map[string]string, len(artifacts))
		for rule, data := range artifacts {
			if digest, ok := digestFor(data); ok {
				out[rule] = digest
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"rules": out})
		return
	}

	if !a.nodeMayUseRule(r, node, name) {
		writeErr(w, http.StatusForbidden, fmt.Errorf("rule %q is not bound to this node", name))
		return
	}

	data, digest, err := a.ruleArtifact(r, name)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	w.Header().Set("ETag", `"`+digest+`"`)
	w.Header().Set("Content-Type", "application/octet-stream")
	if etag != "" && etag == digest {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	_, _ = w.Write(data)
}

func (a *API) nodeMayUseRule(r *http.Request, node panelstore.Node, name string) bool {
	if a.filter == nil {
		return false
	}
	enabled := false
	for _, rule := range a.filter.Rules() {
		if rule.Name == name && rule.Enabled {
			enabled = true
			break
		}
	}
	if !enabled {
		return false
	}
	bindings, err := a.store.ListGeoRuleBindings(r.Context())
	if err != nil {
		return false
	}
	if ids, ok := bindings[name]; ok && len(ids) > 0 {
		return containsID(ids, node.ID)
	}
	return true
}

func (a *API) ruleArtifact(r *http.Request, name string) ([]byte, string, error) {
	if data, digest, ok := a.catalogs.artifact(name); ok {
		return data, digest, nil
	}
	var lines []string
	action := shrules.ActionBlock
	if a.filter != nil {
		for _, rule := range a.filter.Rules() {
			if rule.Name != name {
				continue
			}
			lines = rule.Lines
			action = rule.Action
			break
		}
	}
	if len(lines) == 0 {
		return nil, "", fmt.Errorf("rule %q is empty or missing", name)
	}
	return a.compileRule(r.Context(), name, lines, action)
}

func (a *API) getCatalog(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, a.catalogs.state())
}

type catalogRequest struct {
	SiteURL string `json:"site_url"`
	IPURL   string `json:"ip_url"`
}

func (a *API) updateCatalog(w http.ResponseWriter, r *http.Request) {
	var req catalogRequest
	if err := decodeBody(w, r, &req, 1<<20); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	for _, raw := range []string{req.SiteURL, req.IPURL} {
		if raw == "" {
			continue
		}
		if _, err := panelstore.NormalizeGeoRuleURL(raw); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	a.catalogs.setSources(req.SiteURL, req.IPURL)
	writeJSON(w, http.StatusOK, a.catalogs.state())
}

func (a *API) refreshCatalog(w http.ResponseWriter, r *http.Request) {
	for _, kind := range []shrules.RefKind{shrules.RefSite, shrules.RefIP} {
		if _, err := a.catalogs.download(r.Context(), a.geoClient, kind); err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, a.catalogs.state())
}

func digestFor(data []byte) (string, bool) {
	if len(data) == 0 {
		return "", false
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:8]), true
}

func (a *API) updateRule(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(a.rulesDir) == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("rules dir not set"))
		return
	}
	name := strings.TrimSpace(r.PathValue("name"))
	if name == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("invalid name"))
		return
	}
	safe := sanitizeName(name)
	if safe == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("invalid name"))
		return
	}

	var req struct {
		Name        string   `json:"name"`
		Text        string   `json:"text"`
		Lines       []string `json:"lines"`
		CIDRs       []string `json:"cidrs"`
		ExitNodeIDs *[]int64 `json:"exit_node_ids"`
	}
	if err := decodeBody(w, r, &req, 16<<20); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	text := ruleTextFromRequest(req.Text, req.Lines, req.CIDRs)
	if strings.TrimSpace(text) == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("rule text is required"))
		return
	}
	if _, err := shrules.Parse(text); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	action := shrules.ActionBlock
	if a.filter != nil {
		action = a.filter.Action()
	}
	previousExitIDs := a.geoRuleExitIDs(r.Context(), safe)

	a.geoMu.Lock()
	defer a.geoMu.Unlock()

	if err := writeFile0600(ruleTextPath(a.rulesDir, safe), []byte(text)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}

	resp := map[string]any{"ok": true, "name": safe}
	compiled, digest, compileErr := a.compileRule(r.Context(), safe, strings.Split(strings.TrimSpace(text), "\n"), action)
	if compileErr != nil {
		removeArtifact(a.rulesDir, safe)
		a.catalogs.forget(safe)
		resp["compile_error"] = compileErr.Error()
		if a.logger != nil {
			a.logger.Warn("panel: compile rule "+safe+": ", compileErr)
		}
	} else {
		a.catalogs.mu.Lock()
		a.catalogs.artifacts[safe] = compiledArtifact{data: compiled, digest: digest, at: time.Now()}
		a.catalogs.mu.Unlock()
		resp["artifact_bytes"] = len(compiled)
		resp["artifact_digest"] = digest
	}

	if req.ExitNodeIDs != nil && a.store != nil {
		if err := a.store.ValidateExitNodeIDs(r.Context(), *req.ExitNodeIDs); err != nil {
			writeStoreErr(w, err)
			return
		}
		ids, err := a.store.SetGeoRuleNodes(r.Context(), safe, *req.ExitNodeIDs)
		if err != nil {
			writeStoreErr(w, err)
			return
		}
		resp["exit_node_ids"] = ids
	}

	if err := a.filter.LoadDir(a.rulesDir); err != nil && a.logger != nil {
		a.logger.Warn("panel: reload rules: ", err)
	}
	a.reloadLocalServer(r.Context())

	affected := mergeGeoRuleExitIDs(previousExitIDs, a.geoRuleExitIDs(r.Context(), safe))
	a.redeployExitNodes(affected, "rule profile updated")
	writeJSON(w, http.StatusOK, resp)
}
