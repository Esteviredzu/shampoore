package panelstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
)

const routeColumns = `id, name, exit_node_id, COALESCE(relay_node_id, 0), transport_type, multi_strategy,
	sub_route_ids_json, transport_json, transports_json, user_id, enabled`

func scanRoute(scanner interface{ Scan(...any) error }) (Route, error) {
	var (
		r              Route
		subRouteIDsRaw string
		transportRaw   string
		transportsRaw  string
		enabled        int
	)
	if err := scanner.Scan(&r.ID, &r.Name, &r.ExitNodeID, &r.RelayNodeID, &r.TransportType,
		&r.MultiStrategy, &subRouteIDsRaw, &transportRaw, &transportsRaw, &r.UserID, &enabled); err != nil {
		return Route{}, err
	}
	r.Enabled = enabled != 0
	ids, err := decodeRouteIDs(subRouteIDsRaw)
	if err != nil {
		return Route{}, err
	}
	r.SubRouteIDs = ids
	if strings.TrimSpace(transportRaw) != "" && strings.TrimSpace(transportRaw) != "{}" {
		r.Transport = json.RawMessage(transportRaw)
	}
	if strings.TrimSpace(transportsRaw) != "" && strings.TrimSpace(transportsRaw) != "[]" {
		if err := json.Unmarshal([]byte(transportsRaw), &r.Transports); err != nil {
			return Route{}, fmt.Errorf("panelstore: decode route transports: %w", err)
		}
	}
	if r.Transports == nil {
		r.Transports = []RouteSubflow{}
	}
	return r, nil
}

func decodeRouteIDs(raw string) ([]int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return []int64{}, nil
	}
	var ids []int64
	if err := json.Unmarshal([]byte(raw), &ids); err != nil {
		return nil, fmt.Errorf("panelstore: decode sub-route ids: %w", err)
	}
	return normalizeRouteIDs(ids), nil
}

func normalizeRouteIDs(in []int64) []int64 {
	out := make([]int64, 0, len(in))
	seen := make(map[int64]struct{}, len(in))
	for _, id := range in {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (s *Store) validateRoute(ctx context.Context, r *Route) error {
	r.Name = strings.TrimSpace(r.Name)
	if r.Name == "" {
		return invalidf("route name is required")
	}
	if len(r.Name) > 128 {
		return invalidf("route name is too long")
	}
	r.TransportType = strings.TrimSpace(r.TransportType)
	if !s.transportPolicy().Known(r.TransportType) {
		return invalidf("route %q: unsupported transport type %q", r.Name, r.TransportType)
	}
	r.UserID = strings.TrimSpace(r.UserID)
	if s.transportPolicy().IsMulti(r.TransportType) {
		if err := s.validateMultiRoute(ctx, r); err != nil {
			return err
		}
		return s.validateRelayDomains(ctx, r)
	}
	if r.ExitNodeID <= 0 {
		return invalidf("route %q: exit node is required", r.Name)
	}
	exit, err := s.GetNode(ctx, r.ExitNodeID)
	if err != nil {
		return fmt.Errorf("route %q: exit node: %w", r.Name, err)
	}
	if !exit.IsExit {
		return invalidf("route %q: node %q is not an exit node", r.Name, exit.Name)
	}
	if err := s.validateMultiChildExit(ctx, r); err != nil {
		return err
	}
	r.MultiStrategy = ""
	r.SubRouteIDs = []int64{}
	r.Transports = []RouteSubflow{}
	if err := s.validateRouteSubflow(ctx, r, r.TransportType, r.RelayNodeID, r.Transport); err != nil {
		return err
	}
	return s.validateRelayDomains(ctx, r)
}

func emptyTransportJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("{}")) || bytes.Equal(trimmed, []byte("null"))
}

func (s *Store) validateRouteSubflow(ctx context.Context, r *Route, kind string, relayID int64, raw json.RawMessage) error {
	policy := s.transportPolicy()
	if emptyTransportJSON(raw) {
		raw = nil
	}
	if policy.SupportsRelay(kind) {
		if relayID <= 0 {
			return invalidf("route %q: relay node is required for transport %q", r.Name, kind)
		}
		relay, err := s.GetNode(ctx, relayID)
		if err != nil {
			return fmt.Errorf("route %q: relay node: %w", r.Name, err)
		}
		if !relay.IsRelay {
			return invalidf("route %q: node %q is not a relay node", r.Name, relay.Name)
		}
		if routeDomainFor(kind, raw) == "" {
			return invalidf("route %q: transport %q requires a domain in the route", r.Name, kind)
		}
	} else if relayID > 0 {
		return invalidf("route %q: transport %q works through an external service and does not use a relay node", r.Name, kind)
	}
	if len(raw) > 0 {
		if err := policy.ValidateTransport(kind, raw); err != nil {
			return invalidf("route %q: transport %q: %v", r.Name, kind, err)
		}
	} else if !policy.SupportsRelay(kind) {
		if err := policy.ValidateTransport(kind, nil); err != nil {
			return invalidf("route %q: transport %q requires route-specific transport parameters: %v", r.Name, kind, err)
		}
	}
	return nil
}

func (s *Store) validateMultiExit(ctx context.Context, r *Route) error {
	if r.ExitNodeID <= 0 {
		return invalidf("route %q: exit node is required", r.Name)
	}
	exit, err := s.GetNode(ctx, r.ExitNodeID)
	if err != nil {
		return fmt.Errorf("route %q: exit node: %w", r.Name, err)
	}
	if !exit.IsExit {
		return invalidf("route %q: node %q is not an exit node", r.Name, exit.Name)
	}
	return nil
}

func (s *Store) validateMultiRoute(ctx context.Context, r *Route) error {
	r.MultiStrategy = strings.TrimSpace(r.MultiStrategy)
	strategies := s.transportPolicy().MultiStrategies(r.TransportType)
	if !containsString(strategies, r.MultiStrategy) {
		return invalidf("route %q: multi_strategy %q is not supported by %q", r.Name, r.MultiStrategy, r.TransportType)
	}
	if r.RelayNodeID != 0 {
		return invalidf("route %q: multi-route relays are configured per subflow", r.Name)
	}
	r.Transport = nil
	r.SubRouteIDs = normalizeRouteIDs(r.SubRouteIDs)
	seenChannels := map[string]int{}
	checkChannel := func(kind string, raw json.RawMessage, routeID int64) error {
		key := app.TransportChannelKey(kind, raw)
		if key == "" {
			return nil
		}
		channel := kind + "|" + key
		if previous, ok := seenChannels[channel]; ok {
			return invalidf("route %q: sub-routes %d and %d share the same %s channel %q",
				r.Name, previous, routeID, kind, key)
		}
		seenChannels[channel] = int(routeID)
		return nil
	}
	if len(r.SubRouteIDs) > 0 {
		var exitID int64
		for _, id := range r.SubRouteIDs {
			child, err := s.GetRoute(ctx, id)
			if errors.Is(err, ErrNotFound) {
				return invalidf("route %q: sub-route %d not found", r.Name, id)
			}
			if err != nil {
				return fmt.Errorf("route %q: sub-route %d: %w", r.Name, id, err)
			}
			if s.transportPolicy().IsMulti(child.TransportType) {
				return invalidf("route %q: sub-route %d is itself a multi-route (recursion is not allowed)", r.Name, id)
			}
			if err := checkChannel(child.TransportType, child.Transport, child.ID); err != nil {
				return err
			}
			if exitID == 0 {
				exitID = child.ExitNodeID
			}
			if child.ExitNodeID != exitID {
				return invalidf("route %q: all sub-routes must share the same exit", r.Name)
			}
		}
		if len(r.SubRouteIDs) < 2 {
			return invalidf("route %q: a multi-route requires at least two sub-routes", r.Name)
		}
		r.ExitNodeID = exitID

		r.Transports = []RouteSubflow{}
	}
	if len(r.Transports) == 0 {
		if len(r.SubRouteIDs) == 0 {
			return invalidf("route %q: a multi-route requires at least two transports", r.Name)
		}
		return s.validateMultiExit(ctx, r)
	}
	if len(r.Transports) < 2 {
		return invalidf("route %q: a multi-route requires at least two transports", r.Name)
	}
	for i := range r.Transports {
		sf := &r.Transports[i]
		sf.Type = strings.TrimSpace(sf.Type)
		if sf.Type == "" {
			return invalidf("route %q: transport %d: type required", r.Name, i)
		}
		if !s.transportPolicy().Known(sf.Type) {
			return invalidf("route %q: transport %d: unsupported transport type %q", r.Name, i, sf.Type)
		}
		if s.transportPolicy().IsMulti(sf.Type) {
			return invalidf("route %q: transport %d: nested multi is not allowed", r.Name, i)
		}
		if err := s.validateRouteSubflow(ctx, r, sf.Type, sf.RelayNodeID, sf.Transport); err != nil {
			return err
		}
		if err := checkChannel(sf.Type, sf.Transport, int64(i)); err != nil {
			return err
		}
	}
	return s.validateMultiExit(ctx, r)
}

func (s *Store) multiRoutesUsing(ctx context.Context, id int64) ([]Route, error) {
	kinds := s.transportPolicy().MultiKinds()
	if id <= 0 || len(kinds) == 0 {
		return nil, nil
	}
	placeholders := make([]string, len(kinds))
	args := make([]any, len(kinds))
	for i, kind := range kinds {
		placeholders[i] = "?"
		args[i] = kind
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+routeColumns+` FROM routes WHERE transport_type IN (`+strings.Join(placeholders, ", ")+`)`,
		args...)
	if err != nil {
		return nil, wrapDBErr(err, "list multi routes using sub-route")
	}
	defer rows.Close()
	var out []Route
	for rows.Next() {
		route, err := scanRoute(rows)
		if err != nil {
			return nil, wrapDBErr(err, "scan multi route using sub-route")
		}
		for _, childID := range route.SubRouteIDs {
			if childID == id {
				out = append(out, route)
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, wrapDBErr(err, "list multi routes using sub-route")
	}
	return out, nil
}

func (s *Store) validateMultiChildExit(ctx context.Context, r *Route) error {
	if r.ID <= 0 {
		return nil
	}
	parents, err := s.multiRoutesUsing(ctx, r.ID)
	if err != nil {
		return err
	}
	for _, parent := range parents {
		if parent.ExitNodeID != r.ExitNodeID {
			return invalidf("route %q: exit cannot change while it is used by multi-route %q (%d)", r.Name, parent.Name, parent.ID)
		}
	}
	return nil
}

func removeRouteID(ids []int64, id int64) []int64 {
	out := make([]int64, 0, len(ids))
	for _, candidate := range ids {
		if candidate != id {
			out = append(out, candidate)
		}
	}
	return out
}

func (s *Store) routeConflict(ctx context.Context, r Route, excludeID int64) (int64, error) {
	var id int64
	err := s.db.QueryRowContext(ctx, `SELECT id FROM routes
		WHERE COALESCE(relay_node_id, 0) = ? AND exit_node_id = ? AND transport_type = ?
		  AND multi_strategy = ? AND id <> ?
		LIMIT 1`,
		r.RelayNodeID, r.ExitNodeID, r.TransportType, r.MultiStrategy, excludeID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, wrapDBErr(err, "check route uniqueness")
	}
	return id, nil
}

func (s *Store) routeConflictErr(r Route, existingID int64) error {
	if s.transportPolicy().IsMulti(r.TransportType) {
		return fmt.Errorf("%w: multi-route for exit node %d with strategy %q already exists (route %d)",
			ErrConflict, r.ExitNodeID, r.MultiStrategy, existingID)
	}
	return fmt.Errorf("%w: route for exit node %d (relay %d) with transport %q already exists (route %d)",
		ErrConflict, r.ExitNodeID, r.RelayNodeID, r.TransportType, existingID)
}

func (s *Store) CreateRoute(ctx context.Context, r Route) (Route, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.prepareRoute(ctx, &r, nil); err != nil {
		return Route{}, err
	}
	if err := s.validateRoute(ctx, &r); err != nil {
		return Route{}, err
	}
	if existingID, err := s.routeConflict(ctx, r, 0); err != nil {
		return Route{}, err
	} else if existingID != 0 {
		return Route{}, s.routeConflictErr(r, existingID)
	}
	subRouteIDsRaw, err := json.Marshal(r.SubRouteIDs)
	if err != nil {
		return Route{}, err
	}
	transportsRaw, err := json.Marshal(r.Transports)
	if err != nil {
		return Route{}, err
	}
	transportRaw := "{}"
	if len(r.Transport) > 0 {
		transportRaw = string(r.Transport)
	}
	legacyEntry := r.RelayNodeID
	if legacyEntry == 0 {
		legacyEntry = r.ExitNodeID
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO routes
		(name, entry_node_id, exit_node_id, relay_node_id, transport_type, multi_strategy,
		 sub_route_ids_json, transport_json, transports_json, user_id, enabled)
		VALUES (?, ?, ?, NULLIF(?, 0), ?, ?, ?, ?, ?, ?, ?)`,
		r.Name, legacyEntry, r.ExitNodeID, r.RelayNodeID, r.TransportType, r.MultiStrategy,
		string(subRouteIDsRaw), transportRaw, string(transportsRaw), r.UserID, boolInt(r.Enabled))
	if err != nil {
		return Route{}, wrapDBErr(err, "create route")
	}
	id, err := res.LastInsertId()
	if err != nil {
		return Route{}, fmt.Errorf("panelstore: create route id: %w", err)
	}
	r.ID = id
	if err := s.markNodesNeedDeploy(ctx, s.routeAffectedNodeIDs(ctx, r)); err != nil {
		return Route{}, err
	}
	return r, nil
}

func (s *Store) cleanupRouteServiceUsers(ctx context.Context) error {
	var table string
	if err := s.db.QueryRowContext(ctx,
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'users'`).Scan(&table); err != nil {
		return nil
	}
	if _, err := s.db.ExecContext(ctx,
		`UPDATE routes SET user_id = '' WHERE user_id = 'route-' || CAST(id AS TEXT)`); err != nil {
		return wrapDBErr(err, "clear route service user ids")
	}
	if _, err := s.db.ExecContext(ctx,
		`DELETE FROM users WHERE is_service = 1 AND id GLOB 'route-[0-9]*'`); err != nil {
		return wrapDBErr(err, "delete route service users")
	}
	return nil
}

func (s *Store) GetRoute(ctx context.Context, id int64) (Route, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+routeColumns+` FROM routes WHERE id = ?`, id)
	r, err := scanRoute(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Route{}, fmt.Errorf("%w: route %d", ErrNotFound, id)
	}
	if err != nil {
		return Route{}, wrapDBErr(err, "get route")
	}
	return r, nil
}

func (s *Store) ListRoutes(ctx context.Context) ([]Route, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+routeColumns+` FROM routes ORDER BY id`)
	if err != nil {
		return nil, wrapDBErr(err, "list routes")
	}
	defer rows.Close()
	out := []Route{}
	for rows.Next() {
		r, err := scanRoute(rows)
		if err != nil {
			return nil, wrapDBErr(err, "scan route")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapDBErr(err, "list routes")
	}
	return out, nil
}

func (s *Store) ListRoutesForExit(ctx context.Context, exitNodeID int64) ([]Route, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+routeColumns+` FROM routes WHERE exit_node_id = ? AND enabled = 1 ORDER BY id`, exitNodeID)
	if err != nil {
		return nil, wrapDBErr(err, "list routes for exit")
	}
	defer rows.Close()
	out := []Route{}
	for rows.Next() {
		r, err := scanRoute(rows)
		if err != nil {
			return nil, wrapDBErr(err, "scan route")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapDBErr(err, "list routes for exit")
	}
	return out, nil
}

func (s *Store) UpdateRoute(ctx context.Context, r Route) (Route, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.updateRouteLocked(ctx, r)
}

func (s *Store) updateRouteLocked(ctx context.Context, r Route) (Route, error) {
	existing, err := s.GetRoute(ctx, r.ID)
	if err != nil {
		return Route{}, err
	}
	if err := s.prepareRoute(ctx, &r, &existing); err != nil {
		return Route{}, err
	}
	if err := s.validateRoute(ctx, &r); err != nil {
		return Route{}, err
	}
	if existingID, err := s.routeConflict(ctx, r, r.ID); err != nil {
		return Route{}, err
	} else if existingID != 0 {
		return Route{}, s.routeConflictErr(r, existingID)
	}
	subRouteIDsRaw, err := json.Marshal(r.SubRouteIDs)
	if err != nil {
		return Route{}, err
	}
	transportsRaw, err := json.Marshal(r.Transports)
	if err != nil {
		return Route{}, err
	}
	transportRaw := "{}"
	if len(r.Transport) > 0 {
		transportRaw = string(r.Transport)
	}
	legacyEntry := r.RelayNodeID
	if legacyEntry == 0 {
		legacyEntry = r.ExitNodeID
	}
	old := existing
	res, err := s.db.ExecContext(ctx, `UPDATE routes SET
		name = ?, entry_node_id = ?, exit_node_id = ?, relay_node_id = NULLIF(?, 0),
		transport_type = ?, multi_strategy = ?, sub_route_ids_json = ?,
		transport_json = ?, transports_json = ?, user_id = ?, enabled = ?
		WHERE id = ?`,
		r.Name, legacyEntry, r.ExitNodeID, r.RelayNodeID, r.TransportType, r.MultiStrategy,
		string(subRouteIDsRaw), transportRaw, string(transportsRaw), r.UserID, boolInt(r.Enabled), r.ID)
	if err != nil {
		return Route{}, wrapDBErr(err, "update route")
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return Route{}, fmt.Errorf("%w: route %d", ErrNotFound, r.ID)
	}
	if old.UserID != "" && old.UserID != r.UserID && old.UserID == fmt.Sprintf("route-%d", r.ID) {
		r.UserID = ""
	}
	affectedIDs := append(s.routeAffectedNodeIDs(ctx, old), s.routeAffectedNodeIDs(ctx, r)...)
	if !s.transportPolicy().IsMulti(r.TransportType) {

		parents, parentErr := s.multiRoutesUsing(ctx, r.ID)
		if parentErr != nil {
			return Route{}, parentErr
		}
		for _, parent := range parents {
			affectedIDs = append(affectedIDs, s.routeAffectedNodeIDs(ctx, parent)...)
		}
	}
	if err := s.markNodesNeedDeploy(ctx, affectedIDs); err != nil {
		return Route{}, err
	}
	return r, nil
}

func (s *Store) DeleteRoute(ctx context.Context, id int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	parents, err := s.multiRoutesUsing(ctx, id)
	if err != nil {
		return err
	}
	for _, parent := range parents {
		if len(parent.SubRouteIDs) <= 2 {
			return fmt.Errorf("%w: route %d is used by multi-route %q (%d); remove it from the multi-route first",
				ErrConflict, id, parent.Name, parent.ID)
		}
	}
	for _, parent := range parents {
		parent.SubRouteIDs = removeRouteID(parent.SubRouteIDs, id)
		if _, err := s.updateRouteLocked(ctx, parent); err != nil {
			return fmt.Errorf("route %d: detach from multi-route %q: %w", id, parent.Name, err)
		}
	}
	old, _ := s.GetRoute(ctx, id)
	affectedIDs := s.routeAffectedNodeIDs(ctx, old)
	res, err := s.db.ExecContext(ctx, `DELETE FROM routes WHERE id = ?`, id)
	if err != nil {
		return wrapDBErr(err, "delete route")
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("%w: route %d", ErrNotFound, id)
	}
	if err := s.markNodesNeedDeploy(ctx, affectedIDs); err != nil {
		return err
	}

	return s.pruneUserRouteRefs(ctx, id)
}

func routeDomainFor(kind string, raw json.RawMessage) string {
	if emptyTransportJSON(raw) {
		return ""
	}
	descriptor, ok := app.DescriptorFor(kind)
	if !ok || strings.TrimSpace(descriptor.DomainField) == "" {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return ""
	}
	value, _ := obj[descriptor.DomainField].(string)
	return normalizeRouteHost(value)
}

func normalizeRouteHost(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if strings.HasPrefix(value, "://") {
		value = strings.TrimSpace(strings.TrimPrefix(value, "://"))
	}
	if strings.Contains(value, "://") {
		parsed, err := url.Parse(value)
		if err != nil {
			return ""
		}
		return strings.ToLower(parsed.Host)
	}
	if idx := strings.IndexAny(value, "/?#"); idx >= 0 {
		value = value[:idx]
	}
	return strings.ToLower(strings.TrimSpace(value))
}

type routeRelayDomain struct {
	RelayID int64
	Domain  string
}

func (s *Store) routeRelayDomains(ctx context.Context, r Route) []routeRelayDomain {
	policy := s.transportPolicy()
	var out []routeRelayDomain
	add := func(kind string, relayID int64, raw json.RawMessage) {
		if relayID <= 0 || !policy.SupportsRelay(kind) {
			return
		}
		domain := routeDomainFor(kind, raw)
		if domain == "" {
			return
		}
		out = append(out, routeRelayDomain{RelayID: relayID, Domain: domain})
	}
	if policy.IsMulti(r.TransportType) {
		if len(r.Transports) > 0 {
			for _, sf := range r.Transports {
				add(sf.Type, sf.RelayNodeID, sf.Transport)
			}
		}

		return out
	}
	add(r.TransportType, r.RelayNodeID, r.Transport)
	return out
}

func (s *Store) validateRelayDomains(ctx context.Context, r *Route) error {
	pairs := s.routeRelayDomains(ctx, *r)
	seen := make(map[string]int64, len(pairs))
	for _, pair := range pairs {
		key := fmt.Sprintf("%d|%s", pair.RelayID, pair.Domain)
		if _, ok := seen[key]; ok {
			return invalidf("route %q: domain %q is configured twice on relay node %d", r.Name, pair.Domain, pair.RelayID)
		}
		seen[key] = pair.RelayID
	}
	if len(seen) == 0 {
		return nil
	}
	routes, err := s.ListRoutes(ctx)
	if err != nil {
		return err
	}
	for _, other := range routes {
		if other.ID == r.ID {
			continue
		}
		for _, pair := range s.routeRelayDomains(ctx, other) {
			key := fmt.Sprintf("%d|%s", pair.RelayID, pair.Domain)
			if _, ok := seen[key]; ok {
				return fmt.Errorf("%w: domain %q is already used on relay node %d (route %d)",
					ErrConflict, pair.Domain, pair.RelayID, other.ID)
			}
		}
	}
	return nil
}

func (s *Store) prepareRoute(ctx context.Context, r *Route, previous *Route) error {
	_ = ctx
	policy := s.transportPolicy()
	if policy.IsMulti(r.TransportType) {
		for i := range r.Transports {
			kind := strings.TrimSpace(r.Transports[i].Type)
			if kind == "" {
				continue
			}
			var prev json.RawMessage
			if previous != nil {
				prev = previousSubflowTransport(previous, kind, r.Transports[i].RelayNodeID)
			}
			prepared, err := prepareRouteTransport(kind, r.Transports[i].Transport, prev, policy)
			if err != nil {
				return err
			}
			r.Transports[i].Transport = prepared
		}
		return nil
	}
	var prev json.RawMessage
	if previous != nil {
		prev = previous.Transport
	}
	prepared, err := prepareRouteTransport(r.TransportType, r.Transport, prev, policy)
	if err != nil {
		return err
	}
	r.Transport = prepared
	return nil
}

func previousSubflowTransport(previous *Route, kind string, relayID int64) json.RawMessage {
	var fallback json.RawMessage
	for _, sf := range previous.Transports {
		if sf.Type != kind {
			continue
		}
		if sf.RelayNodeID == relayID {
			return sf.Transport
		}
		if fallback == nil {
			fallback = sf.Transport
		}
	}
	return fallback
}

func (s *Store) routeAffectedNodeIDs(ctx context.Context, r Route) []int64 {
	seen := map[int64]struct{}{}
	add := func(id int64) {
		if id > 0 {
			seen[id] = struct{}{}
		}
	}
	add(r.ExitNodeID)
	add(r.RelayNodeID)
	if s.transportPolicy().IsMulti(r.TransportType) && len(r.SubRouteIDs) > 0 {

		out := make([]int64, 0, len(seen))
		for id := range seen {
			out = append(out, id)
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	for _, sf := range r.Transports {
		add(sf.RelayNodeID)
	}
	for _, childID := range r.SubRouteIDs {
		child, err := s.GetRoute(ctx, childID)
		if err != nil {
			continue
		}
		add(child.ExitNodeID)
		add(child.RelayNodeID)
	}
	out := make([]int64, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
