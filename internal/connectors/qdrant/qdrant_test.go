package qdrant

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestQdrantConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("api-key") != "test-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			_, _ = w.Write([]byte(`{"title":"qdrant - vector search engine","version":"1.12.0"}`))
		case "/collections":
			_, _ = w.Write([]byte(`{"result":{"collections":[{"name":"catalog_embeddings"},{"name":"private_docs"}]}}`))
		case "/collections/catalog_embeddings":
			_, _ = w.Write([]byte(`{
				"result": {
					"points_count": 42,
					"config": {"params": {"vectors": {"size": 768, "distance": "Cosine"}}},
					"payload_schema": {"domain": {"data_type": "keyword"}}
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Token: "test-token"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "qdrant" || meta.Version != "1.12.0" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	scope := map[string]any{"tables": []string{"catalog_embeddings"}}
	structs, err := c.DiscoverStructures(ctx, scope)
	if err != nil || len(structs) != 1 || structs[0].Name != "catalog_embeddings" || structs[0].Type != "vector_collection" {
		t.Fatalf("unexpected structures: %+v (err=%v)", structs, err)
	}

	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 fields (vector + payload.domain), got %+v (err=%v)", fields, err)
	}
	if fields[0].Type != "vector<768,Cosine>" || fields[1].Name != "payload.domain" {
		t.Fatalf("unexpected fields: %+v", fields)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 42 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}

	users, err := c.DiscoverUsers(ctx, nil)
	if err != nil || len(users) != 0 {
		t.Fatalf("expected 0 users, got %+v (err=%v)", users, err)
	}
}

func TestQdrantConnector_AuthError(t *testing.T) {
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
