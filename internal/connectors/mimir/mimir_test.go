package mimir

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/prometheus/api/v1/status/buildinfo":
			_, _ = w.Write([]byte(`{"data":{"version":"2.14.0"}}`))
		case "/prometheus/api/v1/label/__name__/values":
			_, _ = w.Write([]byte(`{"data":["up","http_requests_total"]}`))
		case "/prometheus/api/v1/labels":
			_, _ = w.Write([]byte(`{"data":["__name__","instance","job"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "2.14.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 metrics, got %d, err=%v", len(structs), err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 6 {
		t.Fatalf("expected 6 fields, got %d, err=%v", len(fields), err)
	}
}
