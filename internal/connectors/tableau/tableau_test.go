package tableau

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestTableauConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Tableau-Auth") != "tab_tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/3.22/serverinfo":
			_, _ = w.Write([]byte(`{"serverInfo":{"productVersion":{"value":"2024.2.0"}}}`))
		case "/api/3.22/sites/site-1/workbooks":
			_, _ = w.Write([]byte(`{"workbooks":{"workbook":[{"id":"wb-1","name":"Executive KPIs"}]}}`))
		case "/api/3.22/sites/site-1/datasources":
			_, _ = w.Write([]byte(`{"datasources":{"datasource":[{"id":"ds-1","name":"OrdersExtract","type":"sqlproxy"}]}}`))
		case "/api/3.22/sites/site-1/workbooks/wb-1/views":
			_, _ = w.Write([]byte(`{"views":{"view":[{"id":"v-1","name":"RevenueByRegion"},{"id":"v-2","name":"TopCustomers"}]}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, SiteID: "site-1", Token: "tab_tok"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "tableau" || meta.Version != "2024.2.0" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 structures, got %+v (err=%v)", allStructs, err)
	}

	fields, err := c.DiscoverFields(ctx, map[string]any{"schemas": []string{"workbooks"}})
	if err != nil || len(fields) != 2 || fields[0].Name != "RevenueByRegion" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}
}

func TestTableauConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, SiteID: "site-1"})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
