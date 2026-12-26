package questdb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		switch {
		case q == "SELECT 1":
			_, _ = w.Write([]byte(`{"dataset":[[1]]}`))
		case q == "SELECT version()":
			_, _ = w.Write([]byte(`{"dataset":[["8.1.0"]]}`))
		case q == "SHOW TABLES":
			_, _ = w.Write([]byte(`{"dataset":[["trips"]]}`))
		case strings.HasPrefix(q, "SHOW COLUMNS FROM"):
			_, _ = w.Write([]byte(`{"dataset":[["ts","TIMESTAMP"],["fare","DOUBLE"]]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "8.1.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "trips" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 fields, got %d, err=%v", len(fields), err)
	}
}
