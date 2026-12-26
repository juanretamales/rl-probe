package snowflake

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

func TestSnowflakeConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sf_jwt_token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/api/v2/statements" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body, _ := io.ReadAll(r.Body)
		sqlText := string(body)

		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(sqlText, "SELECT 1"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resultSetMetaData": map[string]any{"rowType": []map[string]string{{"name": "OK"}}},
				"data":              [][]string{{"1"}},
			})
		case strings.Contains(sqlText, "CURRENT_VERSION()"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resultSetMetaData": map[string]any{"rowType": []map[string]string{{"name": "VERSION"}}},
				"data":              [][]string{{"8.42.1"}},
			})
		case strings.Contains(sqlText, "FROM INFORMATION_SCHEMA.TABLES") && strings.Contains(sqlText, "TABLE_TYPE"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resultSetMetaData": map[string]any{"rowType": []map[string]string{
					{"name": "TABLE_CATALOG"}, {"name": "TABLE_SCHEMA"}, {"name": "TABLE_NAME"}, {"name": "TABLE_TYPE"}, {"name": "COMMENT"},
				}},
				"data": [][]string{
					{"ANALYTICS_DB", "PUBLIC", "ORDERS", "BASE TABLE", "Orders fact"},
					{"ANALYTICS_DB", "STAGING", "RAW_EVENTS", "VIEW", ""},
				},
			})
		case strings.Contains(sqlText, "FROM INFORMATION_SCHEMA.COLUMNS"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resultSetMetaData": map[string]any{"rowType": []map[string]string{
					{"name": "TABLE_CATALOG"}, {"name": "TABLE_SCHEMA"}, {"name": "TABLE_NAME"},
					{"name": "COLUMN_NAME"}, {"name": "DATA_TYPE"}, {"name": "IS_NULLABLE"},
					{"name": "COLUMN_DEFAULT"}, {"name": "COMMENT"},
				}},
				"data": [][]string{
					{"ANALYTICS_DB", "PUBLIC", "ORDERS", "ORDER_ID", "NUMBER", "NO", "", "PK"},
					{"ANALYTICS_DB", "PUBLIC", "ORDERS", "TOTAL", "NUMBER(10,2)", "YES", "0", ""},
				},
			})
		case strings.Contains(sqlText, "ROW_COUNT"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resultSetMetaData": map[string]any{"rowType": []map[string]string{
					{"name": "TABLE_CATALOG"}, {"name": "TABLE_SCHEMA"}, {"name": "TABLE_NAME"},
					{"name": "ROW_COUNT"}, {"name": "BYTES"},
				}},
				"data": [][]string{
					{"ANALYTICS_DB", "PUBLIC", "ORDERS", "150000", "4194304"},
				},
			})
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Database: "ANALYTICS_DB", Token: "sf_jwt_token"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "snowflake" || meta.Version != "8.42.1" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 structures, got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"PUBLIC"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || fields[0].Nullable || !fields[1].Nullable {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 150000 || stats[0].Size != 4194304 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestSnowflakeConnector_AuthError(t *testing.T) {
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
