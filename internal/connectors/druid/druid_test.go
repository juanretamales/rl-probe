package druid

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			_, _ = w.Write([]byte(`{"version":"30.0.0"}`))
		case "/druid/coordinator/v1/metadata/datasources":
			_, _ = w.Write([]byte(`[{"name":"wikipedia","segments":[{"dimensions":"page,user","metrics":"count","size":2048}]}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "30.0.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "wikipedia" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 4 {
		t.Fatalf("expected 4 fields, got %d, err=%v", len(fields), err)
	}
	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 1 || stats[0].Size != 2048 {
		t.Fatalf("unexpected stats: %+v, err=%v", stats, err)
	}
}
