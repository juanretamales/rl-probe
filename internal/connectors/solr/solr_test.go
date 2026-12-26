package solr

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/solr/admin/info/system":
			_, _ = w.Write([]byte(`{"lucene":{"solr-spec-version":"9.7.0"}}`))
		case "/solr/admin/cores":
			_, _ = w.Write([]byte(`{"status":{"products":{"index":{"numDocs":500,"sizeInBytes":8192}}}}`))
		case "/solr/products/schema/fields":
			_, _ = w.Write([]byte(`{"fields":[{"name":"id","type":"string","required":true},{"name":"title","type":"text_general","required":false}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "9.7.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "products" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 fields, got %d, err=%v", len(fields), err)
	}
	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 500 || stats[0].Size != 8192 {
		t.Fatalf("unexpected stats: %+v, err=%v", stats, err)
	}
}
