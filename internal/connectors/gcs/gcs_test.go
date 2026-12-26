package gcs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestGCSConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer gcs_tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/storage/v1/b":
			_, _ = w.Write([]byte(`{"items":[{"name":"raw-gcs"},{"name":"curated-gcs"}]}`))
		case "/storage/v1/b/raw-gcs/o":
			_, _ = w.Write([]byte(`{"items":[
				{"name":"orders/2026/orders.csv","size":"1500"},
				{"name":"orders/2026/items.csv","size":"500"},
				{"name":"events/signup.json","size":"250"}
			]}`))
		case "/storage/v1/b/curated-gcs/o":
			_, _ = w.Write([]byte(`{"items":[]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Token: "gcs_tok"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "gcs" || meta.Version != "v1" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	scope := map[string]any{"databases": []string{"raw-gcs"}}
	structs, err := c.DiscoverStructures(ctx, scope)
	if err != nil || len(structs) != 2 || structs[0].Name != "events" || structs[1].Name != "orders" {
		t.Fatalf("unexpected structures: %+v (err=%v)", structs, err)
	}

	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 10 {
		t.Fatalf("expected 10 fields, got %d (err=%v)", len(fields), err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 2 || stats[1].Table != "orders" || stats[1].RowCount != 2 || stats[1].Size != 2000 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestGCSConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
