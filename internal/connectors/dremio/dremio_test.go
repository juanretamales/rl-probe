package dremio

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/catalog":
			_, _ = w.Write([]byte(`{"data":[{"id":"ds-1","path":["analytics","orders"],"type":"DATASET"}]}`))
		case "/api/v3/catalog/ds-1":
			_, _ = w.Write([]byte(`{"fields":[{"name":"order_id","type":{"name":"INT"}},{"name":"amount","type":{"name":"FLOAT"}}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "dremio" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "orders" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 fields, got %d, err=%v", len(fields), err)
	}
}
