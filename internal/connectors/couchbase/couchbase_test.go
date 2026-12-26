package couchbase

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pools":
			_, _ = w.Write([]byte(`{"implementationVersion":"7.6.2-enterprise"}`))
		case "/pools/default/buckets":
			_, _ = w.Write([]byte(`[{"name":"travel-sample","bucketType":"couchbase","basicStats":{"itemCount":31591,"diskUsed":1048576}}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "7.6.2-enterprise" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "travel-sample" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 31591 {
		t.Fatalf("unexpected stats: %+v, err=%v", stats, err)
	}
}
