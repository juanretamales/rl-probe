package powerbi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestPowerBIConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer pbi_aad_tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/groups":
			_, _ = w.Write([]byte(`{"value":[{"id":"ws-1","name":"Finance"}]}`))
		case "/groups/ws-1/datasets":
			_, _ = w.Write([]byte(`{"value":[{"id":"ds-1","name":"RevenueModel"}]}`))
		case "/groups/ws-1/reports":
			_, _ = w.Write([]byte(`{"value":[{"id":"rep-1","name":"Quarterly PnL"}]}`))
		case "/groups/ws-1/datasets/ds-1/tables":
			_, _ = w.Write([]byte(`{"value":[{"name":"Sales","columns":[{"name":"OrderID","dataType":"Int64"},{"name":"Amount","dataType":"Double"}]}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Token: "pbi_aad_tok"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "powerbi" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 structures (1 dataset + 1 report), got %+v (err=%v)", allStructs, err)
	}

	fields, err := c.DiscoverFields(ctx, map[string]any{"schemas": []string{"datasets"}})
	if err != nil || len(fields) != 2 || fields[0].Name != "Sales.OrderID" || fields[1].Type != "Double" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}
}

func TestPowerBIConnector_AuthError(t *testing.T) {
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
