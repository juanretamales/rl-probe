package neo4j

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/domain"
)

func TestNeo4jConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != "neo4j" || p != "secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/" {
			_, _ = w.Write([]byte(`{"neo4j_version":"5.26.0","neo4j_edition":"community"}`))
			return
		}
		if r.URL.Path == "/db/neo4j/tx/commit" {
			body, _ := io.ReadAll(r.Body)
			stmt := string(body)
			switch {
			case strings.Contains(stmt, "RETURN 1"):
				_, _ = w.Write([]byte(`{"results":[{"columns":["ok"],"data":[{"row":[1]}]}],"errors":[]}`))
			case strings.Contains(stmt, "db.labels()"):
				_, _ = w.Write([]byte(`{"results":[{"columns":["label"],"data":[{"row":["Customer"]},{"row":["Order"]}]}],"errors":[]}`))
			case strings.Contains(stmt, "db.relationshipTypes()"):
				_, _ = w.Write([]byte(`{"results":[{"columns":["relationshipType"],"data":[{"row":["PLACED"]}]}],"errors":[]}`))
			case strings.Contains(stmt, "nodeTypeProperties()"):
				_, _ = w.Write([]byte(`{"results":[{"columns":["nodeLabels","propertyName","propertyTypes","mandatory"],"data":[
					{"row":[["Customer"],"email",["String"],true]},
					{"row":[["Customer"],"tier",["String"],false]}
				]}],"errors":[]}`))
			case strings.Contains(stmt, "count(*)"):
				_, _ = w.Write([]byte(`{"results":[{"columns":["label","cnt"],"data":[{"row":["Customer",42]}]}],"errors":[]}`))
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{}, "errors": []any{}})
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, User: "neo4j", Password: "secret"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "neo4j" || meta.Version != "5.26.0" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 3 {
		t.Fatalf("expected 3 structures (2 labels + 1 rel), got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"labels"}, "tables": []string{"Customer"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || fields[0].Nullable || !fields[1].Nullable {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 42 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestNeo4jConnector_AuthError(t *testing.T) {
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
