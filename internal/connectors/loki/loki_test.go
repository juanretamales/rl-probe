package loki

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/loki/api/v1/status/buildinfo":
			_, _ = w.Write([]byte(`{"version":"3.2.0"}`))
		case "/loki/api/v1/labels":
			_, _ = w.Write([]byte(`{"status":"success","data":["app","job","level"]}`))
		case "/loki/api/v1/label/job/values":
			_, _ = w.Write([]byte(`{"status":"success","data":["api-gateway","worker"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "3.2.0" || meta.Name != "loki" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 structs, got %d, err=%v", len(structs), err)
	}
	fields, err := c.DiscoverFields(ctx, map[string]any{"tables": []string{"api-gateway"}})
	if err != nil || len(fields) != 3 {
		t.Fatalf("expected 3 scoped fields, got %d, err=%v", len(fields), err)
	}
	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 2 || stats[0].RowCount != 3 {
		t.Fatalf("unexpected stats: %+v, err=%v", stats, err)
	}
}
