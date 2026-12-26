package iceberg

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestIcebergConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			_, _ = w.Write([]byte(`{"defaults":{"format-version":"2"},"overrides":{}}`))
		case "/v1/namespaces":
			_, _ = w.Write([]byte(`{"namespaces":[["lakehouse"],["staging"]]}`))
		case "/v1/namespaces/lakehouse/tables":
			_, _ = w.Write([]byte(`{"identifiers":[{"namespace":["lakehouse"],"name":"orders"}]}`))
		case "/v1/namespaces/staging/tables":
			_, _ = w.Write([]byte(`{"identifiers":[{"namespace":["staging"],"name":"raw_events"}]}`))
		case "/v1/namespaces/lakehouse/tables/orders":
			_, _ = w.Write([]byte(`{
				"metadata": {
					"format-version": 2,
					"current-schema-id": 1,
					"current-snapshot-id": 1001,
					"schemas": [{
						"schema-id": 1,
						"fields": [
							{"id": 1, "name": "order_id", "required": true, "type": "long", "doc": "Order PK"},
							{"id": 2, "name": "amount", "required": false, "type": "decimal(10,2)"}
						]
					}],
					"snapshots": [{
						"snapshot-id": 1001,
						"summary": {"total-records": "12500", "total-files-size": "1048576"}
					}]
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Database: "lakehouse_cat"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "iceberg_rest" || meta.Version != "v2" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 iceberg tables, got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"lakehouse"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || fields[0].Nullable || !fields[1].Nullable {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 12500 || stats[0].Size != 1048576 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestIcebergConnector_AuthError(t *testing.T) {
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
