package panelstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
)

type legacyNodeTransport struct {
	Type         string `json:"type"`
	Domain       string `json:"domain"`
	DecoyRepoURL string `json:"decoy_repo_url,omitempty"`
	Enabled      bool   `json:"enabled"`
}

func (s *Store) migrateLegacyRouteTransports(ctx context.Context) error {
	hasLegacy, err := s.hasColumn(ctx, "nodes", "transports_json")
	if err != nil || !hasLegacy {
		return err
	}
	transportsByNode, secretsByNode, err := s.legacyNodeTransportData(ctx)
	if err != nil {
		return err
	}
	if len(transportsByNode) == 0 && len(secretsByNode) == 0 {
		return nil
	}

	rows, err := s.db.QueryContext(ctx, `SELECT id, entry_node_id, exit_node_id,
		COALESCE(relay_node_id, 0), transport_type, transport_json FROM routes ORDER BY id`)
	if err != nil {
		return wrapDBErr(err, "list routes for legacy transport migration")
	}
	type routeRow struct {
		id    int64
		entry int64
		exit  int64
		relay int64
		kind  string
		raw   string
	}
	var routes []routeRow
	for rows.Next() {
		var route routeRow
		if err := rows.Scan(&route.id, &route.entry, &route.exit, &route.relay, &route.kind, &route.raw); err != nil {
			rows.Close()
			return wrapDBErr(err, "scan route for legacy transport migration")
		}
		routes = append(routes, route)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return wrapDBErr(err, "list routes for legacy transport migration")
	}
	rows.Close()

	for _, route := range routes {
		descriptor, ok := app.DescriptorFor(route.kind)
		if !ok || descriptor.Caps.Multi != nil {

			continue
		}
		patch := map[string]any{}
		for _, nodeID := range []int64{route.relay, route.exit, route.entry} {
			for _, legacy := range transportsByNode[nodeID] {
				if strings.TrimSpace(legacy.Type) != route.kind || !legacy.Enabled {
					continue
				}
				applyLegacyTransport(patch, descriptor, legacy)
			}
			applyLegacySecrets(patch, descriptor, secretsByNode[nodeID])
		}
		if len(patch) == 0 {
			continue
		}
		updated, changed, err := mergeMissingTransportFields(route.raw, patch)
		if err != nil {
			return fmt.Errorf("panelstore: route %d: migrate legacy transport: %w", route.id, err)
		}
		if !changed {
			continue
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE routes SET transport_json = ? WHERE id = ?`, updated, route.id); err != nil {
			return wrapDBErr(err, "migrate legacy route transport")
		}
	}
	return nil
}

func (s *Store) hasColumn(ctx context.Context, table, column string) (bool, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT name FROM pragma_table_info(%q)`, table))
	if err != nil {
		return false, fmt.Errorf("panelstore: read %s schema: %w", table, err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return false, fmt.Errorf("panelstore: scan %s schema: %w", table, err)
		}
		if name == column {
			return true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("panelstore: read %s schema: %w", table, err)
	}
	return false, nil
}

func (s *Store) legacyNodeTransportData(ctx context.Context) (map[int64][]legacyNodeTransport, map[int64]map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, transports_json, generated_secrets_json FROM nodes ORDER BY id`)
	if err != nil {
		return nil, nil, wrapDBErr(err, "list nodes for legacy transport migration")
	}
	defer rows.Close()
	transports := make(map[int64][]legacyNodeTransport)
	secrets := make(map[int64]map[string]string)
	for rows.Next() {
		var (
			id           int64
			transportsJS string
			secretsJS    sql.NullString
		)
		if err := rows.Scan(&id, &transportsJS, &secretsJS); err != nil {
			return nil, nil, wrapDBErr(err, "scan node for legacy transport migration")
		}
		var list []legacyNodeTransport
		if strings.TrimSpace(transportsJS) != "" {
			if err := json.Unmarshal([]byte(transportsJS), &list); err != nil {
				return nil, nil, fmt.Errorf("panelstore: node %d transports: %w", id, err)
			}
		}
		if len(list) > 0 {
			transports[id] = list
		}
		if secretsJS.Valid && strings.TrimSpace(secretsJS.String) != "" {
			var values map[string]string
			if err := json.Unmarshal([]byte(secretsJS.String), &values); err != nil {
				return nil, nil, fmt.Errorf("panelstore: node %d secrets: %w", id, err)
			}
			if len(values) > 0 {
				secrets[id] = values
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, wrapDBErr(err, "list nodes for legacy transport migration")
	}
	return transports, secrets, nil
}

func applyLegacyTransport(patch map[string]any, descriptor app.Descriptor, legacy legacyNodeTransport) {
	domain := strings.TrimSpace(legacy.Domain)
	if domain != "" {
		field := strings.TrimSpace(descriptor.DomainField)
		if field == "" {

			for _, candidate := range descriptor.Fields {
				if candidate.Required && candidate.Type == app.FieldTypeText {
					field = candidate.Key
					break
				}
			}
		}
		if field != "" {
			if current, _ := patch[field].(string); strings.TrimSpace(current) == "" {
				patch[field] = app.NormalizeSchemeURL(domain, descriptor.DefaultScheme)
			}
		}
	}
	if decoy := strings.TrimSpace(legacy.DecoyRepoURL); decoy != "" {
		patch["decoy_repo_url"] = decoy
	}
}

func applyLegacySecrets(patch map[string]any, descriptor app.Descriptor, secrets map[string]string) {
	if len(secrets) == 0 || descriptor.Caps.Secrets == nil {
		return
	}
	for _, spec := range descriptor.Caps.Secrets.SecretSpecs() {
		if spec.Key == "" {
			continue
		}
		if existing, ok := patch[spec.Key].(string); ok && strings.TrimSpace(existing) != "" {

			continue
		}
		value := ""
		for _, key := range append([]string{spec.Key}, spec.Aliases...) {
			if candidate := strings.TrimSpace(secrets[key]); candidate != "" {
				value = candidate
				break
			}
		}
		if value == "" {
			continue
		}
		patch[spec.Key] = value
		for _, alias := range spec.Aliases {
			if alias = strings.TrimSpace(alias); alias != "" {
				patch[alias] = value
			}
		}
	}
}

func mergeMissingTransportFields(raw string, patch map[string]any) (string, bool, error) {
	obj := map[string]any{}
	if trimmed := strings.TrimSpace(raw); trimmed != "" && trimmed != "{}" {
		if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
			return "", false, err
		}
	}
	changed := false
	for key, value := range patch {
		if existing, ok := obj[key]; ok {
			if text, isText := existing.(string); isText {
				if strings.TrimSpace(text) != "" {
					continue
				}
			} else if existing != nil {
				continue
			}
		}
		obj[key] = value
		changed = true
	}
	if !changed {
		return raw, false, nil
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return "", false, err
	}
	return string(out), true, nil
}
