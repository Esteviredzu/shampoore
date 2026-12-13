package panel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/provisioner"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
)

func (a *API) registerControlPlane(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/nodes", a.listNodes)
	mux.HandleFunc("POST /api/nodes", a.createNode)
	mux.HandleFunc("GET /api/nodes/{id}", a.getNode)
	mux.HandleFunc("PUT /api/nodes/{id}", a.updateNode)
	mux.HandleFunc("DELETE /api/nodes/{id}", a.deleteNode)
	mux.HandleFunc("POST /api/nodes/{id}/deploy", a.deployNode)
	mux.HandleFunc("POST /api/nodes/{id}/start", a.startNode)
	mux.HandleFunc("POST /api/nodes/{id}/stop", a.stopNode)
	mux.HandleFunc("POST /api/nodes/redeploy-all", a.redeployAllNodes)
	mux.HandleFunc("POST /api/nodes/deploy-pending", a.deployPendingNodes)

	mux.HandleFunc("GET /api/routes", a.listRoutes)
	mux.HandleFunc("POST /api/routes", a.createRoute)
	mux.HandleFunc("GET /api/routes/{id}", a.getRoute)
	mux.HandleFunc("POST /api/routes/{id}/deploy", a.deployRouteNodes)
	mux.HandleFunc("PUT /api/routes/{id}", a.updateRoute)
	mux.HandleFunc("DELETE /api/routes/{id}", a.deleteRoute)

	mux.HandleFunc("GET /api/users", a.listUsers)
	mux.HandleFunc("POST /api/users", a.createUser)
	mux.HandleFunc("GET /api/users/{id}", a.getUser)
	mux.HandleFunc("GET /api/users/{id}/bundle", a.userBundle)
	mux.HandleFunc("PUT /api/users/{id}", a.updateUser)
	mux.HandleFunc("PATCH /api/users/{id}", a.updateUser)
	mux.HandleFunc("DELETE /api/users/{id}", a.deleteUser)
	mux.HandleFunc("POST /api/users/{id}/reset-traffic", a.resetUserTraffic)
	mux.HandleFunc("POST /api/users/{id}/rotate-key", a.rotateUserEncryptionKey)

	mux.HandleFunc("GET /api/settings", a.getSettings)
	mux.HandleFunc("PUT /api/settings", a.updateSettings)
	mux.HandleFunc("DELETE /api/settings/domain", a.deleteSettingsDomain)
	mux.HandleFunc("POST /api/settings/caddy", a.syncCaddy)

	mux.HandleFunc("GET /api/georules", a.listGeoRuleSources)
	mux.HandleFunc("POST /api/georules/import-url", a.importGeoRule)
	mux.HandleFunc("POST /api/georules/{name}/refresh", a.refreshGeoRule)
	mux.HandleFunc("PUT /api/georules/{name}/nodes", a.updateGeoRuleNodes)
	mux.HandleFunc("DELETE /api/georules/{name}", a.deleteRule)
	mux.HandleFunc("GET /api/catalog", a.getCatalog)
	mux.HandleFunc("PUT /api/catalog", a.updateCatalog)
	mux.HandleFunc("POST /api/catalog/refresh", a.refreshCatalog)
}

func (a *API) registerSystemRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/system/version", a.systemVersion)
	mux.HandleFunc("GET /api/system/update", a.checkSystemUpdate)
	mux.HandleFunc("POST /api/system/update", a.installSystemUpdate)
}

func decodeBody(w http.ResponseWriter, r *http.Request, dst any, limit int64) error {
	if limit <= 0 {
		limit = 1 << 20
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid request body: %w", err)
	}
	return nil
}

func writeStoreErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, panelstore.ErrNotFound):
		writeErr(w, http.StatusNotFound, err)
	case errors.Is(err, panelstore.ErrConflict):
		writeErr(w, http.StatusConflict, err)
	case errors.Is(err, panelstore.ErrInvalid):
		writeErr(w, http.StatusBadRequest, err)
	default:
		writeErr(w, http.StatusInternalServerError, err)
	}
}

func pathID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(strings.TrimSpace(r.PathValue("id")), 10, 64)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("invalid id")
	}
	return id, nil
}

func (a *API) listNodes(w http.ResponseWriter, r *http.Request) {
	nodes, err := a.store.ListNode(r.Context())
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, nodes)
}

func (a *API) createNode(w http.ResponseWriter, r *http.Request) {
	var node panelstore.Node
	if err := decodeBody(w, r, &node, 1<<20); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	node.ID = 0
	created, err := a.store.CreateNode(r.Context(), node)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (a *API) getNode(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	node, err := a.store.GetNode(r.Context(), id)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, node)
}

func (a *API) updateNode(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var node panelstore.Node
	if err := decodeBody(w, r, &node, 1<<20); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	node.ID = id
	updated, err := a.store.UpdateNode(r.Context(), node)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	a.syncLocalCaddy(context.Background())
	if updated.Status == panelstore.NodeStatusDeployed || updated.Status == panelstore.NodeStatusOnline {
		a.scheduleRedeployIfDeployed(updated.ID)
	}
	writeJSON(w, http.StatusOK, updated)
}

func (a *API) deleteNode(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	node, err := a.store.GetNode(r.Context(), id)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	force := false
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("force"))) {
	case "1", "true", "yes":
		force = true
	}

	a.cancelDeploy(id, 30*time.Second)
	nodeMu := a.nodeLock(id)
	nodeMu.Lock()
	defer nodeMu.Unlock()

	var cleanup *provisioner.CleanupResult
	if a.provisioner != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
		cleanup, err = a.provisioner.CleanupNode(ctx, node)
		cancel()
		if err != nil && !force {
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"error":   fmt.Sprintf("cleanup failed: %v (retry with ?force=true if the VPS is already gone)", err),
				"cleanup": cleanup,
			})
			return
		}
	}

	routes, _ := a.store.ListRoutes(r.Context())
	affectedExits := make(map[int64]struct{})
	for _, route := range routes {
		if route.ExitNodeID != id {
			affectedExits[route.ExitNodeID] = struct{}{}
		}
	}

	if err := a.store.DeleteNode(r.Context(), id); err != nil {
		writeStoreErr(w, err)
		return
	}
	a.syncLocalCaddy(context.Background())
	for exitID := range affectedExits {
		a.scheduleRedeployIfDeployed(exitID)
	}
	response := map[string]any{"ok": true}
	if cleanup != nil {
		response["cleanup"] = cleanup
	}
	if err != nil && force {
		response["warning"] = fmt.Sprintf("server cleanup failed, node removed anyway: %v", err)
	}
	writeJSON(w, http.StatusOK, response)
}

func (a *API) startNode(w http.ResponseWriter, r *http.Request) {
	a.setNodeRunning(w, r, true)
}

func (a *API) stopNode(w http.ResponseWriter, r *http.Request) {
	a.setNodeRunning(w, r, false)
}

func (a *API) setNodeRunning(w http.ResponseWriter, r *http.Request, running bool) {
	if a.provisioner == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("provisioner is not configured"))
		return
	}
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	node, err := a.store.GetNode(r.Context(), id)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if node.Status == panelstore.NodeStatusNew {
		writeErr(w, http.StatusConflict, fmt.Errorf("node %q is not deployed yet", node.Name))
		return
	}

	a.cancelDeploy(id, 30*time.Second)
	nodeMu := a.nodeLock(id)
	nodeMu.Lock()
	defer nodeMu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
	defer cancel()
	result, err := a.provisioner.SetNodeRunning(ctx, node, running)

	statusCtx, statusCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer statusCancel()
	if err != nil {
		_ = a.store.SetNodeStatus(statusCtx, id, node.Status, err.Error())
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error":   err.Error(),
			"service": result,
		})
		return
	}

	status := panelstore.NodeStatusDeployed
	if !running {
		status = panelstore.NodeStatusStopped
	}
	if err := a.store.SetNodeStatus(statusCtx, id, status, ""); err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (a *API) listRoutes(w http.ResponseWriter, r *http.Request) {
	routes, err := a.store.ListRoutes(r.Context())
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	nodes, _ := a.store.ListNode(r.Context())
	byID := routeplan.NewNodeSet(nodes)
	routesByID := make(map[int64]panelstore.Route, len(routes))
	for _, route := range routes {
		routesByID[route.ID] = route
	}
	out := make([]panelstore.Route, 0, len(routes))
	for _, route := range routes {
		out = append(out, a.decorateRoute(r.Context(), route, byID, routesByID))
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *API) decorateRoute(ctx context.Context, route panelstore.Route, nodes routeplan.NodeSet, routesByID map[int64]panelstore.Route) panelstore.Route {
	view := route
	view.TransportLabel = app.TransportLabel(route.TransportType)
	if descriptor, ok := app.DescriptorFor(route.TransportType); ok && descriptor.Caps.Multi != nil {

		view.Engine = ""
		view.EngineLabel = ""
	} else {
		view.Engine = app.DescriptorEngine(route.TransportType)
		view.EngineLabel = app.EngineLabel(route.TransportType)
	}
	routes := make([]panelstore.Route, 0, len(routesByID))
	for _, item := range routesByID {
		routes = append(routes, item)
	}
	parents := routeplan.MultiParents(routes)[route.ID]
	if len(parents) > 0 {
		view.InMulti = true
		for _, parent := range parents {
			view.MultiParents = append(view.MultiParents, panelstore.RouteParentView{
				ID: parent.ID, Name: parent.Name, Type: parent.TransportType, Active: parent.Enabled,
			})
		}
	}
	relayName := func(id int64) string {
		if node, ok := nodes[id]; ok {
			return node.Name
		}
		return "#" + strconv.FormatInt(id, 10)
	}
	exitName := relayName(route.ExitNodeID)
	if descriptor, ok := app.DescriptorFor(route.TransportType); ok && descriptor.Caps.Multi != nil {
		parts := make([]string, 0, len(route.Transports))
		for _, sf := range routeplan.Subflows(route, routesByID) {
			name := sf.Type
			if d, ok := app.DescriptorFor(sf.Type); ok && d.DisplayName != "" {
				name = d.DisplayName
			}
			if sf.RelayNodeID > 0 {
				parts = append(parts, "["+name+" via "+relayName(sf.RelayNodeID)+"]")
			} else {
				parts = append(parts, "["+name+"]")
			}
		}
		view.Topology = "Client → " + strings.Join(parts, " + ") + " → " + exitName
	} else {
		name := route.TransportType
		if d, ok := app.DescriptorFor(route.TransportType); ok && d.DisplayName != "" {
			name = d.DisplayName
		}
		if route.RelayNodeID > 0 {
			view.Topology = "Client → [" + relayName(route.RelayNodeID) + "] → " + exitName
		} else {
			view.Topology = "Client → [" + name + "] → " + exitName
		}
	}
	seen := map[int64]struct{}{}
	addNode := func(id int64, role string) {
		if id <= 0 {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		if node, ok := nodes[id]; ok {
			view.DeployNodes = append(view.DeployNodes, panelstore.RouteNodeView{
				ID: node.ID, Name: node.Name, Role: role, Status: node.Status,
				Online:      node.Online,
				NeedsDeploy: node.NeedsDeploy,
				LastError:   node.LastError, UpdatedAt: node.UpdatedAt,
			})
		}
	}
	for _, sf := range routeplan.Subflows(route, routesByID) {
		addNode(sf.RelayNodeID, "relay")
	}
	addNode(route.RelayNodeID, "relay")
	addNode(route.ExitNodeID, "exit")
	return view
}

func (a *API) createRoute(w http.ResponseWriter, r *http.Request) {
	var route panelstore.Route
	if err := decodeBody(w, r, &route, 1<<20); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	route.ID = 0
	created, err := a.store.CreateRoute(r.Context(), route)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (a *API) getRoute(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	route, err := a.store.GetRoute(r.Context(), id)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	nodes, _ := a.store.ListNode(r.Context())
	routes, _ := a.store.ListRoutes(r.Context())
	routesByID := make(map[int64]panelstore.Route, len(routes))
	for _, item := range routes {
		routesByID[item.ID] = item
	}
	writeJSON(w, http.StatusOK, a.decorateRoute(r.Context(), route, routeplan.NewNodeSet(nodes), routesByID))
}

func (a *API) updateRoute(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var route panelstore.Route
	if err := decodeBody(w, r, &route, 1<<20); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	route.ID = id
	updated, err := a.store.UpdateRoute(r.Context(), route)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (a *API) deleteRoute(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := a.store.GetRoute(r.Context(), id); err != nil {
		writeStoreErr(w, err)
		return
	}
	if err := a.store.DeleteRoute(r.Context(), id); err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

type userView struct {
	panelstore.User
	Online          bool   `json:"online"`
	CurrentSpeedBPS int64  `json:"current_speed_bps"`
	SubscriptionURL string `json:"subscription_url,omitempty"`
	BundleURL       string `json:"bundle_url,omitempty"`
}

func (a *API) userView(u panelstore.User) userView {
	now := time.Now()
	view := userView{User: u, Online: u.Online(now), CurrentSpeedBPS: a.speed.Speed(u.ID, now)}
	if url := a.currentPublicURL(); url != "" {
		view.SubscriptionURL = strings.TrimRight(url, "/") + "/sub/" + u.SubToken
	}
	if u.ID != "" {
		view.BundleURL = "/api/users/" + u.ID + "/bundle"
	}
	return view
}

func (a *API) listUsers(w http.ResponseWriter, r *http.Request) {
	users, err := a.store.ListUsers(r.Context())
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	out := make([]userView, 0, len(users))
	for _, u := range users {
		if u.IsService {
			continue
		}
		out = append(out, a.userView(u))
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *API) createUser(w http.ResponseWriter, r *http.Request) {
	var req struct {
		panelstore.User
		RouteIDs *[]int64 `json:"route_ids"`
	}
	if err := decodeBody(w, r, &req, 1<<20); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	user := req.User
	if req.RouteIDs != nil && user.AllowedRouteIDs == nil {
		user.AllowedRouteIDs = *req.RouteIDs
	}
	created, err := a.store.CreateUser(r.Context(), user)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, a.userView(created))
}

func (a *API) getUser(w http.ResponseWriter, r *http.Request) {
	user, err := a.store.GetUser(r.Context(), r.PathValue("id"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, a.userView(user))
}

func (a *API) userBundle(w http.ResponseWriter, r *http.Request) {
	user, err := a.store.GetUser(r.Context(), r.PathValue("id"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	bundle, err := a.offlineBundle(r, user)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, bundle)
}

type userUpdateRequest struct {
	Name              *string         `json:"name"`
	SubToken          *string         `json:"sub_token"`
	Enabled           *bool           `json:"enabled"`
	ExpiresAt         json.RawMessage `json:"expires_at"`
	TrafficLimitBytes *int64          `json:"traffic_limit_bytes"`
	MaxSpeedKBps      *int64          `json:"max_speed_kbps"`
	AllowedRouteIDs   *[]int64        `json:"allowed_route_ids"`
	RouteIDs          *[]int64        `json:"route_ids"`
}

func (a *API) updateUser(w http.ResponseWriter, r *http.Request) {
	var req userUpdateRequest
	if err := decodeBody(w, r, &req, 1<<20); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	user, err := a.store.GetUser(r.Context(), r.PathValue("id"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if req.Name != nil {
		user.Name = *req.Name
	}
	if req.SubToken != nil {
		user.SubToken = *req.SubToken
	}
	if req.Enabled != nil {
		user.Enabled = *req.Enabled
	}
	if req.TrafficLimitBytes != nil {
		user.TrafficLimitBytes = *req.TrafficLimitBytes
	}
	if req.MaxSpeedKBps != nil {
		if *req.MaxSpeedKBps < 0 {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("max_speed_kbps must not be negative"))
			return
		}
		user.MaxSpeedKBps = *req.MaxSpeedKBps
	}
	if len(req.ExpiresAt) > 0 {
		raw := strings.TrimSpace(string(req.ExpiresAt))
		if raw == "" || raw == "null" {
			user.ExpiresAt = time.Time{}
		} else {
			var expires time.Time
			if err := json.Unmarshal(req.ExpiresAt, &expires); err != nil {
				writeErr(w, http.StatusBadRequest, fmt.Errorf("expires_at: %w", err))
				return
			}
			user.ExpiresAt = expires
		}
	}
	switch {
	case req.AllowedRouteIDs != nil:
		user.AllowedRouteIDs = *req.AllowedRouteIDs
	case req.RouteIDs != nil:
		user.AllowedRouteIDs = *req.RouteIDs
	}
	updated, err := a.store.UpdateUser(r.Context(), user)
	if err != nil {
		writeStoreErr(w, err)
		return
	}

	writeJSON(w, http.StatusOK, a.userView(updated))
}

func (a *API) deleteUser(w http.ResponseWriter, r *http.Request) {
	if err := a.store.DeleteUser(r.Context(), r.PathValue("id")); err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (a *API) resetUserTraffic(w http.ResponseWriter, r *http.Request) {
	if err := a.store.ResetUserTraffic(r.Context(), r.PathValue("id")); err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (a *API) rotateUserEncryptionKey(w http.ResponseWriter, r *http.Request) {
	updated, err := a.store.RotateUserEncryptionPassword(r.Context(), r.PathValue("id"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, a.userView(updated))
}
