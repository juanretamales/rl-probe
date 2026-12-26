package trino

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

func TestTrinoConnector_DiscoveryAndScope(t *testing.T) {
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/info":
			_, _ = w.Write([]byte(`{"nodeVersion":{"version":"467"},"starting":false}`))
		case "/v1/statement":
			body, _ := io.ReadAll(r.Body)
			sqlText := string(body)
			if strings.Contains(sqlText, "information_schema.tables") {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"nextUri": srvURL + "/v1/statement/page2",
					"columns": []map[string]string{
						{"name": "table_catalog"}, {"name": "table_schema"}, {"name": "table_name"}, {"name": "table_type"},
					},
					"data": [][]any{
						{"tpch", "tiny", "orders", "BASE TABLE"},
					},
				})
				return
			}
			if strings.Contains(sqlText, "information_schema.columns") {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"columns": []map[string]string{
						{"name": "table_catalog"}, {"name": "table_schema"}, {"name": "table_name"},
						{"name": "column_name"}, {"name": "data_type"}, {"name": "is_nullable"},
						{"name": "column_default"}, {"name": "comment"},
					},
					"data": [][]any{
						{"tpch", "tiny", "orders", "orderkey", "bigint", "NO", nil, "PK"},
						{"tpch", "tiny", "orders", "totalprice", "double", "YES", nil, nil},
					},
				})
				return
			}
		case "/v1/statement/page2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"columns": []map[string]string{
					{"name": "table_catalog"}, {"name": "table_schema"}, {"name": "table_name"}, {"name": "table_type"},
				},
				"data": [][]any{
					{"tpch", "sf1", "customer", "BASE TABLE"},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	srvURL = srv.URL
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Catalog: "tpch", User: "rl_probe"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "trino" || meta.Version != "467" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 structures across 2 pages, got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"tiny"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 fields in tiny schema, got %+v (err=%v)", fields, err)
	}
	if fields[0].Nullable || !fields[1].Nullable {
		t.Fatalf("unexpected nullable flags: %+v", fields)
	}
}

func TestTrinoConnector_AuthError(t *testing.T) {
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
