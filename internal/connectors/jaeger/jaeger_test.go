package jaeger

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/services":
			_, _ = w.Write([]byte(`{"data":["frontend","orders"]}`))
		case "/api/services/frontend/operations":
			_, _ = w.Write([]byte(`{"data":["GET /home","GET /health"]}`))
		case "/api/services/orders/operations":
			_, _ = w.Write([]byte(`{"data":["POST /orders"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "jaeger" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 structs, got %d, err=%v", len(structs), err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 3 {
		t.Fatalf("expected 3 fields, got %d, err=%v", len(fields), err)
	}
	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 2 {
		t.Fatalf("expected 2 stats, got %d, err=%v", len(stats), err)
	}
}
