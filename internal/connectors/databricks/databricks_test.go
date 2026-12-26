package databricks

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestDatabricksConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer dapi_secret_tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/2.1/unity-catalog/catalogs":
			_, _ = w.Write([]byte(`{"catalogs":[{"name":"main"},{"name":"system"}]}`))
		case "/api/2.1/unity-catalog/schemas":
			_, _ = w.Write([]byte(`{"schemas":[{"name":"sales"},{"name":"information_schema"}]}`))
		case "/api/2.1/unity-catalog/tables":
			_, _ = w.Write([]byte(`{
				"tables": [{
					"catalog_name": "main",
					"schema_name": "sales",
					"name": "orders",
					"table_type": "MANAGED",
					"comment": "Managed Delta table",
					"columns": [
						{"name": "order_id", "type_text": "bigint", "nullable": false, "comment": "PK"},
						{"name": "amount", "type_text": "decimal(10,2)", "nullable": true}
					]
				}]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Token: "dapi_secret_tok"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "databricks" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "orders" {
		t.Fatalf("unexpected structures: %+v (err=%v)", structs, err)
	}

	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 2 || fields[0].Nullable || !fields[1].Nullable {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 1 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestDatabricksConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
