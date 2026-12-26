package opensearch

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestOpenSearchConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			_, _ = w.Write([]byte(`{"name":"node-1","version":{"number":"2.18.0"}}`))
		case "/_cat/indices":
			_, _ = w.Write([]byte(`[
				{"index":".opensearch-observability","docs.count":"1","store.size":"100"},
				{"index":"ecommerce-orders","docs.count":"320","store.size":"81920"},
				{"index":"app-logs","docs.count":"1500","store.size":"262144"}
			]`))
		case "/ecommerce-orders/_mapping":
			_, _ = w.Write([]byte(`{
				"ecommerce-orders": {
					"mappings": {
						"properties": {
							"order_id": {"type": "keyword"},
							"total": {"type": "double"},
							"customer": {
								"properties": {
									"email": {"type": "keyword"}
								}
							}
						}
					}
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "opensearch" || meta.Version != "2.18.0" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	// System index "." should be filtered out automatically
	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 non-system indices, got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"tables": []string{"ecommerce-orders"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 4 {
		t.Fatalf("expected 4 flattened fields, got %+v (err=%v)", fields, err)
	}
	if fields[0].Name != "customer" || fields[0].Type != "object" || fields[1].Name != "customer.email" {
		t.Fatalf("unexpected nested mapping fields: %+v", fields)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 320 || stats[0].Size != 81920 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestOpenSearchConnector_AuthError(t *testing.T) {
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
