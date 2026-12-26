package looker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestLookerConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer lkr_tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/4.0/versions":
			_, _ = w.Write([]byte(`{"looker_release_version":"24.18.0"}`))
		case "/api/4.0/lookml_models":
			_, _ = w.Write([]byte(`[{"name":"ecommerce","explores":[{"name":"orders","description":"Orders explore"}]}]`))
		case "/api/4.0/lookml_models/ecommerce/explores/orders":
			_, _ = w.Write([]byte(`{
				"fields": {
					"dimensions": [{"name":"orders.id","type":"number","description":"Order PK"}],
					"measures": [{"name":"orders.total_revenue","type":"sum","description":"Total"}]
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Token: "lkr_tok"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "looker" || meta.Version != "24.18.0" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Schema != "ecommerce" || structs[0].Name != "orders" {
		t.Fatalf("unexpected structures: %+v (err=%v)", structs, err)
	}

	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 2 || fields[0].Name != "orders.id" || fields[1].Type != "sum" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}
}

func TestLookerConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
