package panelstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const nodeColumns = `id, name, ssh_host, ssh_port, ssh_user, ssh_private_key, ssh_password,
	is_relay, is_exit, needs_deploy, config_revision, node_secret, generated_secrets_json,
	status, last_error, cpu_percent, mem_used_bytes, mem_total_bytes,
	disk_used_bytes, disk_total_bytes, last_seen, updated_at`

func scanNode(scanner interface{ Scan(...any) error }, policy TransportPolicy) (Node, error) {
	var (
		n               Node
		isRelay, isExit int
		needsDeploy     int
		secretsRaw      string
		lastSeenRaw     string
		updatedRaw      string
	)
	err := scanner.Scan(
		&n.ID, &n.Name, &n.SSHHost, &n.SSHPort, &n.SSHUser, &n.SSHPrivateKey,
		&n.SSHPassword, &isRelay, &isExit, &needsDeploy, &n.ConfigRevision, &n.NodeSecret,
		&secretsRaw, &n.Status, &n.LastError, &n.CPUPercent, &n.MemUsedBytes,
		&n.MemTotalBytes, &n.DiskUsedBytes, &n.DiskTotalBytes, &lastSeenRaw, &updatedRaw,
	)
	if err != nil {
		return Node{}, err
	}
	n.IsRelay = isRelay != 0
	n.IsExit = isExit != 0
	n.NeedsDeploy = needsDeploy != 0
	n.LastSeen = parseTime(lastSeenRaw)
	n.UpdatedAt = parseTime(updatedRaw)
	n.Online = n.IsOnline(time.Now())

	if n.Status == NodeStatusOffline {
		n.Online = false
	}
	if err := json.Unmarshal([]byte(secretsRaw), &n.GeneratedSecrets); err != nil {
		return Node{}, fmt.Errorf("panelstore: decode generated secrets: %w", err)
	}
	if n.GeneratedSecrets == nil {
		n.GeneratedSecrets = map[string]string{}
	}
	_ = policy
	return n, nil
}

func (s *Store) validateNode(n *Node) error {
	n.Name = strings.TrimSpace(n.Name)
	if n.Name == "" {
		return invalidf("node name is required")
	}
	if len(n.Name) > 128 {
		return invalidf("node name is too long")
	}
	if !n.IsRelay && !n.IsExit {
		return invalidf("node %q must be a relay or an exit", n.Name)
	}
	n.SSHHost = strings.TrimSpace(n.SSHHost)
	n.SSHUser = strings.TrimSpace(n.SSHUser)
	n.NodeSecret = strings.TrimSpace(n.NodeSecret)
	if n.SSHUser == "" {
		n.SSHUser = "root"
	}
	if n.SSHPort == 0 {
		n.SSHPort = 22
	}
	if n.SSHPort < 1 || n.SSHPort > 65535 {
		return invalidf("node %q: invalid ssh port %d", n.Name, n.SSHPort)
	}
	if n.Status == "" {
		n.Status = NodeStatusNew
	}
	if n.GeneratedSecrets == nil {
		n.GeneratedSecrets = map[string]string{}
	}
	return nil
}

func (s *Store) CreateNode(ctx context.Context, n Node) (Node, error) {
	policy := s.transportPolicy()
	if err := s.validateNode(&n); err != nil {
		return Node{}, err
	}
	if err := ensureSecrets(&n, policy); err != nil {
		return Node{}, err
	}
	secretsRaw, err := json.Marshal(n.GeneratedSecrets)
	if err != nil {
		return Node{}, err
	}
	n.NeedsDeploy = true
	n.ConfigRevision = 1
	n.UpdatedAt = time.Now().UTC()

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.ExecContext(ctx, `INSERT INTO nodes
		(name, ssh_host, ssh_port, ssh_user, ssh_private_key, ssh_password,
		 is_relay, is_exit, needs_deploy, config_revision, node_secret, generated_secrets_json,
		 status, last_error, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		n.Name, n.SSHHost, n.SSHPort, n.SSHUser, n.SSHPrivateKey, n.SSHPassword,
		boolInt(n.IsRelay), boolInt(n.IsExit), boolInt(n.NeedsDeploy), n.ConfigRevision, n.NodeSecret,
		string(secretsRaw), n.Status, n.LastError, formatTime(n.UpdatedAt))
	if err != nil {
		return Node{}, wrapDBErr(err, "create node")
	}
	id, err := res.LastInsertId()
	if err != nil {
		return Node{}, fmt.Errorf("panelstore: create node id: %w", err)
	}
	n.ID = id
	return n, nil
}

func (s *Store) GetNode(ctx context.Context, id int64) (Node, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+nodeColumns+` FROM nodes WHERE id = ?`, id)
	n, err := scanNode(row, s.transportPolicy())
	if errors.Is(err, sql.ErrNoRows) {
		return Node{}, fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	if err != nil {
		return Node{}, wrapDBErr(err, "get node")
	}
	return n, nil
}

func (s *Store) FindNodeBySecret(ctx context.Context, secret string) (Node, error) {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return Node{}, fmt.Errorf("%w: empty node secret", ErrNotFound)
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+nodeColumns+` FROM nodes WHERE node_secret = ?`, secret)
	n, err := scanNode(row, s.transportPolicy())
	if errors.Is(err, sql.ErrNoRows) {
		return Node{}, fmt.Errorf("%w: node secret", ErrNotFound)
	}
	if err != nil {
		return Node{}, wrapDBErr(err, "find node by secret")
	}
	return n, nil
}

func (s *Store) ListNode(ctx context.Context) ([]Node, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+nodeColumns+` FROM nodes ORDER BY name`)
	if err != nil {
		return nil, wrapDBErr(err, "list nodes")
	}
	defer rows.Close()
	out := []Node{}
	for rows.Next() {
		n, err := scanNode(rows, s.transportPolicy())
		if err != nil {
			return nil, wrapDBErr(err, "scan node")
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapDBErr(err, "list nodes")
	}
	return out, nil
}

func (s *Store) UpdateNode(ctx context.Context, n Node) (Node, error) {
	policy := s.transportPolicy()
	existing, err := s.GetNode(ctx, n.ID)
	if err != nil {
		return Node{}, err
	}
	n.NodeSecret = strings.TrimSpace(n.NodeSecret)
	if n.NodeSecret == "" {
		n.NodeSecret = existing.NodeSecret
	}

	if strings.TrimSpace(n.SSHPrivateKey) == "" && strings.TrimSpace(n.SSHPassword) == "" {
		n.SSHPrivateKey = existing.SSHPrivateKey
		n.SSHPassword = existing.SSHPassword
	}
	if n.GeneratedSecrets == nil {
		n.GeneratedSecrets = existing.GeneratedSecrets
	} else {
		merged := make(map[string]string, len(existing.GeneratedSecrets)+len(n.GeneratedSecrets))
		for k, v := range existing.GeneratedSecrets {
			merged[k] = v
		}
		for k, v := range n.GeneratedSecrets {
			merged[k] = v
		}
		n.GeneratedSecrets = merged
	}
	if n.Status == "" {
		n.Status = existing.Status
	}
	if n.LastError == "" {
		n.LastError = existing.LastError
	}
	if err := s.validateNode(&n); err != nil {
		return Node{}, err
	}
	if err := ensureSecrets(&n, policy); err != nil {
		return Node{}, err
	}

	n.CPUPercent = existing.CPUPercent
	n.MemUsedBytes = existing.MemUsedBytes
	n.MemTotalBytes = existing.MemTotalBytes
	n.DiskUsedBytes = existing.DiskUsedBytes
	n.DiskTotalBytes = existing.DiskTotalBytes
	n.LastSeen = existing.LastSeen
	n.Online = n.IsOnline(time.Now()) && n.Status != NodeStatusOffline
	n.NeedsDeploy = true
	n.ConfigRevision = existing.ConfigRevision + 1
	n.UpdatedAt = time.Now().UTC()
	secretsRaw, err := json.Marshal(n.GeneratedSecrets)
	if err != nil {
		return Node{}, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.ExecContext(ctx, `UPDATE nodes SET
		name = ?, ssh_host = ?, ssh_port = ?, ssh_user = ?, ssh_private_key = ?,
		ssh_password = ?, is_relay = ?, is_exit = ?, needs_deploy = ?,
		config_revision = ?, node_secret = ?, generated_secrets_json = ?, status = ?,
		last_error = ?, updated_at = ?
		WHERE id = ?`,
		n.Name, n.SSHHost, n.SSHPort, n.SSHUser, n.SSHPrivateKey, n.SSHPassword,
		boolInt(n.IsRelay), boolInt(n.IsExit), boolInt(n.NeedsDeploy), n.ConfigRevision,
		n.NodeSecret, string(secretsRaw), n.Status, n.LastError, formatTime(n.UpdatedAt), n.ID)
	if err != nil {
		return Node{}, wrapDBErr(err, "update node")
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return Node{}, fmt.Errorf("%w: node %d", ErrNotFound, n.ID)
	}
	return n, nil
}

func (s *Store) DeleteNode(ctx context.Context, id int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	routeIDs, err := s.routesTouchingNode(ctx, id)
	if err != nil {
		return err
	}
	staleIDs, err := s.pruneDependentMultiRoutes(ctx, id)
	if err != nil {
		return err
	}
	routeIDs = append(routeIDs, staleIDs...)
	affectedNodes := map[int64]struct{}{}
	for _, routeID := range routeIDs {
		route, err := s.GetRoute(ctx, routeID)
		if err != nil {
			continue
		}
		for _, nodeID := range s.routeAffectedNodeIDs(ctx, route) {
			if nodeID != id {
				affectedNodes[nodeID] = struct{}{}
			}
		}
	}
	res, err := s.db.ExecContext(ctx, `DELETE FROM nodes WHERE id = ?`, id)
	if err != nil {
		return wrapDBErr(err, "delete node")
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	remaining := make([]int64, 0, len(affectedNodes))
	for nodeID := range affectedNodes {
		remaining = append(remaining, nodeID)
	}
	if err := s.markNodesNeedDeploy(ctx, remaining); err != nil {
		return err
	}

	return s.pruneUserRouteRefs(ctx, routeIDs...)
}

func (s *Store) routesTouchingNode(ctx context.Context, nodeID int64) ([]int64, error) {
	patternA := fmt.Sprintf("%%\"relay_node_id\":%d,%%", nodeID)
	patternB := fmt.Sprintf("%%\"relay_node_id\":%d}%%", nodeID)
	rows, err := s.db.QueryContext(ctx,
		`SELECT id FROM routes WHERE relay_node_id = ? OR exit_node_id = ?
		   OR transports_json LIKE ? OR transports_json LIKE ?`,
		nodeID, nodeID, patternA, patternB)
	if err != nil {
		return nil, wrapDBErr(err, "list node routes")
	}
	defer rows.Close()
	out := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, wrapDBErr(err, "scan node route")
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapDBErr(err, "list node routes")
	}
	return out, nil
}

func (s *Store) pruneDependentMultiRoutes(ctx context.Context, nodeID int64) ([]int64, error) {
	patternA := fmt.Sprintf("%%\"relay_node_id\":%d,%%", nodeID)
	patternB := fmt.Sprintf("%%\"relay_node_id\":%d}%%", nodeID)
	childIDs := make(map[int64]struct{})
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM routes WHERE relay_node_id = ? OR exit_node_id = ?
		   OR transports_json LIKE ? OR transports_json LIKE ?`,
		nodeID, nodeID, patternA, patternB)
	if err != nil {
		return nil, wrapDBErr(err, "list node routes")
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, wrapDBErr(err, "scan node route")
		}
		childIDs[id] = struct{}{}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, wrapDBErr(err, "list node routes")
	}
	if len(childIDs) == 0 {
		return nil, nil
	}

	multiKinds := s.transportPolicy().MultiKinds()
	if len(multiKinds) == 0 {
		return nil, nil
	}
	var directStale []int64
	for id := range childIDs {
		for _, kind := range multiKinds {
			var count int
			if err := s.db.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM routes WHERE id = ? AND transport_type = ?`, id, kind).Scan(&count); err != nil {
				return nil, wrapDBErr(err, "check multi route node")
			}
			if count > 0 {
				directStale = append(directStale, id)
				if _, err := s.db.ExecContext(ctx, `DELETE FROM routes WHERE id = ?`, id); err != nil {
					return nil, wrapDBErr(err, "delete dependent multi route")
				}
				break
			}
		}
	}
	placeholders := make([]string, len(multiKinds))
	multiArgs := make([]any, len(multiKinds))
	for i, kind := range multiKinds {
		placeholders[i] = "?"
		multiArgs[i] = kind
	}
	multiRows, err := s.db.QueryContext(ctx,
		`SELECT id, sub_route_ids_json FROM routes WHERE transport_type IN (`+strings.Join(placeholders, ",")+`)`,
		multiArgs...)
	if err != nil {
		return nil, wrapDBErr(err, "list multi routes")
	}
	var stale []int64
	for multiRows.Next() {
		var id int64
		var raw string
		if err := multiRows.Scan(&id, &raw); err != nil {
			multiRows.Close()
			return nil, wrapDBErr(err, "scan multi route")
		}
		ids, err := decodeRouteIDs(raw)
		if err != nil {
			multiRows.Close()
			return nil, err
		}
		for _, childID := range ids {
			if _, ok := childIDs[childID]; ok {
				stale = append(stale, id)
				break
			}
		}
	}
	err = multiRows.Err()
	multiRows.Close()
	if err != nil {
		return nil, wrapDBErr(err, "list multi routes")
	}
	for _, id := range stale {
		if _, err := s.db.ExecContext(ctx, `DELETE FROM routes WHERE id = ?`, id); err != nil {
			return nil, wrapDBErr(err, "delete stale multi route")
		}
	}
	return append(stale, directStale...), nil
}

func (s *Store) RecordNodeMetrics(ctx context.Context, id int64, m NodeMetrics) error {
	if m.CPUPercent < 0 || m.CPUPercent > 100 {
		return invalidf("node %d: cpu_percent %.2f is out of range", id, m.CPUPercent)
	}
	if m.MemTotalBytes > 0 && m.MemUsedBytes > m.MemTotalBytes {
		return invalidf("node %d: memory usage exceeds total", id)
	}
	if m.DiskTotalBytes > 0 && m.DiskUsedBytes > m.DiskTotalBytes {
		return invalidf("node %d: disk usage exceeds total", id)
	}
	now := time.Now().UTC()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.ExecContext(ctx, `UPDATE nodes SET
		cpu_percent = ?, mem_used_bytes = ?, mem_total_bytes = ?,
		disk_used_bytes = ?, disk_total_bytes = ?,
		last_seen = ?, status = ?, last_error = ''
		WHERE id = ?`,
		m.CPUPercent, m.MemUsedBytes, m.MemTotalBytes,
		m.DiskUsedBytes, m.DiskTotalBytes, formatTime(now), NodeStatusOnline, id)
	if err != nil {
		return wrapDBErr(err, "record node metrics")
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	return nil
}

func (s *Store) SetNodeStatus(ctx context.Context, id int64, status, lastErr string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.ExecContext(ctx,
		`UPDATE nodes SET status = ?, last_error = ? WHERE id = ?`,
		status, lastErr, id)
	if err != nil {
		return wrapDBErr(err, "set node status")
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	return nil
}

func (s *Store) MarkNodeOfflineIfStale(ctx context.Context, id int64, lastSeen time.Time, reason string) (bool, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.ExecContext(ctx,
		`UPDATE nodes SET status = ?, last_error = ?
		 WHERE id = ? AND status IN (?, ?) AND last_seen = ?`,
		NodeStatusOffline, reason, id, NodeStatusOnline, NodeStatusDeployed, formatTime(lastSeen))
	if err != nil {
		return false, wrapDBErr(err, "mark node offline")
	}
	affected, _ := res.RowsAffected()
	return affected > 0, nil
}

func (s *Store) RecordNodeDeploy(ctx context.Context, id int64, status, lastErr string, revision int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.ExecContext(ctx,
		`UPDATE nodes SET status = ?, last_error = ?, updated_at = ?,
			needs_deploy = CASE WHEN ? = 1 AND config_revision = ? THEN 0 ELSE needs_deploy END
		 WHERE id = ?`,
		status, lastErr, formatTime(time.Now()), boolInt(status == NodeStatusDeployed), revision, id)
	if err != nil {
		return wrapDBErr(err, "record node deploy")
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	return nil
}

func (s *Store) MarkNodesNeedDeploy(ctx context.Context, ids []int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.markNodesNeedDeploy(ctx, ids)
}

func (s *Store) markNodesNeedDeploy(ctx context.Context, ids []int64) error {
	unique := make([]int64, 0, len(ids))
	seen := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if len(unique) == 0 {
		return nil
	}
	placeholders := make([]string, len(unique))
	args := make([]any, len(unique))
	for i, id := range unique {
		placeholders[i] = "?"
		args[i] = id
	}
	if _, err := s.db.ExecContext(ctx,
		`UPDATE nodes SET needs_deploy = 1, config_revision = config_revision + 1
		 WHERE id IN (`+strings.Join(placeholders, ",")+`)`, args...); err != nil {
		return wrapDBErr(err, "mark nodes need deploy")
	}
	return nil
}

func (s *Store) ListNodesNeedingDeploy(ctx context.Context) ([]Node, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+nodeColumns+` FROM nodes WHERE needs_deploy = 1 ORDER BY name`)
	if err != nil {
		return nil, wrapDBErr(err, "list nodes needing deploy")
	}
	defer rows.Close()
	out := []Node{}
	for rows.Next() {
		n, err := scanNode(rows, s.transportPolicy())
		if err != nil {
			return nil, wrapDBErr(err, "scan node needing deploy")
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapDBErr(err, "list nodes needing deploy")
	}
	return out, nil
}

func (s *Store) ClearNodeNeedsDeploy(ctx context.Context, id int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.ExecContext(ctx, `UPDATE nodes SET needs_deploy = 0 WHERE id = ?`, id)
	if err != nil {
		return wrapDBErr(err, "clear node needs deploy")
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	return nil
}

func (s *Store) TouchNode(ctx context.Context, id int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.ExecContext(ctx,
		`UPDATE nodes SET status = ?, last_error = '', last_seen = ? WHERE id = ?`,
		NodeStatusOnline, formatTime(time.Now()), id)
	if err != nil {
		return wrapDBErr(err, "touch node")
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("%w: node %d", ErrNotFound, id)
	}
	return nil
}
