package cataloghttp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			_, _ = w.Write([]byte(`ok`))
		case "/v1/metadata":
			_, _ = w.Write([]byte(`{"name":"athena","version":"3.0"}`))
		case "/v1/structures":
			_, _ = w.Write([]byte(`[{"database":"aws","schema":"analytics","name":"events","type":"table"}]`))
		case "/v1/fields":
			_, _ = w.Write([]byte(`[{"database":"aws","schema":"analytics","table":"events","name":"id","type":"string"}]`))
		case "/v1/statistics":
			_, _ = w.Write([]byte(`[{"database":"aws","schema":"analytics","table":"events","row_count":42,"size_bytes":1024}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{EngineName: "athena", BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "athena" || meta.Version != "3.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 1 {
		t.Fatalf("unexpected fields: %+v, err=%v", fields, err)
	}
	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 42 {
		t.Fatalf("unexpected stats: %+v, err=%v", stats, err)
	}
}
