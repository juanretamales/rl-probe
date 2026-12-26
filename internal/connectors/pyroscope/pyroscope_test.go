package pyroscope

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ready":
			_, _ = w.Write([]byte(`ready`))
		case "/pyroscope/api/v1/label/values":
			_, _ = w.Write([]byte(`{"names":["billing-svc","search-svc"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "pyroscope" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 apps, got %d, err=%v", len(structs), err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 8 {
		t.Fatalf("expected 8 fields, got %d, err=%v", len(fields), err)
	}
}
