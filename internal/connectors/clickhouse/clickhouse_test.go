package clickhouse

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/domain"
)

func TestClickHouseConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("readonly") != "1" {
			t.Errorf("expected readonly=1 query param, got %q", r.URL.RawQuery)
		}
		bodyBytes, _ := io.ReadAll(r.Body)
		sqlText := string(bodyBytes)

		var resp map[string]any
		switch {
		case strings.Contains(sqlText, "SELECT 1"):
			resp = map[string]any{"data": []map[string]any{{"ok": 1}}}
		case strings.Contains(sqlText, "version()"):
			resp = map[string]any{"data": []map[string]any{{"version": "24.8.1"}}}
		case strings.Contains(sqlText, "FROM system.tables") && strings.Contains(sqlText, "engine"):
			resp = map[string]any{"data": []map[string]any{
				{"database": "rl_sample", "name": "orders", "engine": "MergeTree", "comment": "Orders fact"},
				{"database": "rl_sample", "name": "orders_mv", "engine": "MaterializedView", "comment": ""},
				{"database": "other_db", "name": "logs", "engine": "MergeTree", "comment": ""},
			}}
		case strings.Contains(sqlText, "FROM system.columns"):
			resp = map[string]any{"data": []map[string]any{
				{"database": "rl_sample", "table": "orders", "name": "order_id", "type": "UInt64", "is_in_primary_key": 1, "default_expression": "", "comment": "PK"},
				{"database": "rl_sample", "table": "orders", "name": "note", "type": "Nullable(String)", "is_in_primary_key": 0, "default_expression": "''", "comment": ""},
			}}
		case strings.Contains(sqlText, "total_rows"):
			resp = map[string]any{"data": []map[string]any{
				{"database": "rl_sample", "name": "orders", "total_rows": "150", "total_bytes": 4096},
			}}
		case strings.Contains(sqlText, "FROM system.users"):
			resp = map[string]any{"data": []map[string]any{
				{"name": "rl_test", "auth_type": "sha256_password"},
				{"name": "default", "auth_type": "no_password"},
			}}
		default:
			t.Fatalf("unexpected query: %s", sqlText)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Database: "rl_sample", User: "rl_test", Password: "pw"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "clickhouse" || meta.Version != "24.8.1" {
		t.Fatalf("unexpected metadata: %+v, err=%v", meta, err)
	}

	scope := map[string]any{"databases": []string{"rl_sample"}}
	structs, err := c.DiscoverStructures(ctx, scope)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 structures in rl_sample, got %d (err=%v)", len(structs), err)
	}
	if structs[0].Type != "table" || structs[1].Type != "view" {
		t.Fatalf("unexpected structure types: %+v", structs)
	}

	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 fields, got %d (err=%v)", len(fields), err)
	}
	if !fields[0].IsPK || !fields[1].Nullable {
		t.Fatalf("unexpected PK/Nullable flags: %+v", fields)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 150 || stats[0].Size != 4096 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}

	users, err := c.DiscoverUsers(ctx, map[string]any{"users": []string{"rl_test"}})
	if err != nil || len(users) != 1 || !users[0].HasPassword {
		t.Fatalf("unexpected users: %+v (err=%v)", users, err)
	}
}

func TestClickHouseConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
