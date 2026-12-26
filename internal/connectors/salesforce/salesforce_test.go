package salesforce

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/services/data/v60.0/sobjects":
			_, _ = w.Write([]byte(`{"sobjects":[{"name":"Account","queryable":true}]}`))
		case "/services/data/v60.0/sobjects/Account/describe":
			_, _ = w.Write([]byte(`{"fields":[{"name":"Id","type":"id","nillable":false},{"name":"Name","type":"string","nillable":true}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "salesforce" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "Account" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 fields, got %d, err=%v", len(fields), err)
	}
}
