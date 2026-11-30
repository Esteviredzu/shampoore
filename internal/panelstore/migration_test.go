package panelstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"
)

func openRawSQLite(path string) (*sql.DB, error) {
	return sql.Open("sqlite", path)
}

func TestOpenMigratesLegacyNodeTransportsIntoRoutes(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy-routes.db")

	store, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	relay, err := store.CreateNode(ctx, Node{Name: "legacy-relay", SSHHost: "203.0.113.1", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exit, err := store.CreateNode(ctx, Node{Name: "legacy-exit", SSHHost: "198.51.100.1", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	route, err := store.CreateRoute(ctx, Route{
		Name: "legacy-raw", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: "raw_ws",
		Transport:     []byte(`{"server_url":"wss://old.example.com","password":"old","raw_ws_password":"old"}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var secrets map[string]string
	if err := json.Unmarshal([]byte(mustString(t, store, `SELECT generated_secrets_json FROM nodes WHERE id = ?`, relay.ID)), &secrets); err != nil {
		t.Fatal(err)
	}
	secrets["raw_ws_password"] = "legacy-pass"
	secretsJSON, _ := json.Marshal(secrets)
	if _, err := store.db.Exec(`ALTER TABLE nodes ADD COLUMN transports_json TEXT NOT NULL DEFAULT '[]'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`UPDATE nodes SET generated_secrets_json = ? WHERE id = ?`, string(secretsJSON), relay.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`UPDATE nodes SET transports_json = ? WHERE id = ?`,
		`[{"type":"raw_ws","domain":"ws.example.com","decoy_repo_url":"https://github.com/acme/site","enabled":true}]`, relay.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`UPDATE routes SET transport_json = '{}' WHERE id = ?`, route.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("reopen legacy database: %v", err)
	}
	defer reopened.Close()
	migrated, err := reopened.GetRoute(ctx, route.ID)
	if err != nil {
		t.Fatal(err)
	}
	var transport map[string]any
	if err := json.Unmarshal(migrated.Transport, &transport); err != nil {
		t.Fatal(err)
	}
	if transport["server_url"] != "wss://ws.example.com" {
		t.Fatalf("server_url = %v (%s)", transport["server_url"], migrated.Transport)
	}
	if transport["decoy_repo_url"] != "https://github.com/acme/site" {
		t.Fatalf("decoy_repo_url = %v", transport["decoy_repo_url"])
	}
	if transport["raw_ws_password"] != "legacy-pass" || transport["password"] != "legacy-pass" {
		t.Fatalf("legacy secrets = %v", transport)
	}
	hasLegacy, err := reopened.hasColumn(ctx, "nodes", "transports_json")
	if err != nil {
		t.Fatal(err)
	}
	if hasLegacy {
		t.Fatal("nodes.transports_json was not dropped after the migration")
	}
}

func mustString(t *testing.T, store *Store, query string, args ...any) string {
	t.Helper()
	var value string
	if err := store.db.QueryRow(query, args...).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestOpenDropsLegacyNodeTransportsColumn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := openRawSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE nodes (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		name TEXT NOT NULL UNIQUE,
		ssh_host TEXT NOT NULL DEFAULT '',
		ssh_port INTEGER NOT NULL DEFAULT 22,
		ssh_user TEXT NOT NULL DEFAULT 'root',
		ssh_private_key TEXT NOT NULL DEFAULT '',
		ssh_password TEXT NOT NULL DEFAULT '',
		is_relay INTEGER NOT NULL DEFAULT 0,
		is_exit INTEGER NOT NULL DEFAULT 0,
		transports_json TEXT NOT NULL DEFAULT '[]',
		node_secret TEXT NOT NULL UNIQUE,
		generated_secrets_json TEXT NOT NULL DEFAULT '{}',
		socks_port INTEGER NOT NULL DEFAULT 0,
		status TEXT NOT NULL DEFAULT 'new',
		last_error TEXT NOT NULL DEFAULT '',
		updated_at TEXT NOT NULL
	)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO nodes
		(name, ssh_host, is_relay, node_secret, transports_json, updated_at)
		VALUES ('legacy-relay', '203.0.113.1', 1, 'legacy-secret', '[{"type":"raw_ws"}]', '2026-01-01T00:00:00Z')`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := Open(context.Background(), path)
	if err != nil {
		t.Fatalf("open legacy database: %v", err)
	}
	defer store.Close()
	node, err := store.GetNode(context.Background(), 1)
	if err != nil {
		t.Fatalf("get legacy node: %v", err)
	}
	if node.Name != "legacy-relay" || !node.IsRelay {
		t.Fatalf("legacy node = %+v", node)
	}
	rows, err := store.db.Query(`SELECT name FROM pragma_table_info('nodes')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		if name == "transports_json" {
			t.Fatal("legacy nodes.transports_json column was not dropped")
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}
