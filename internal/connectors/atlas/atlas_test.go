package atlas

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAtlasConnector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/atlas/admin/version":
			_, _ = w.Write([]byte(`{"Version":"2.3.0","Name":"apache-atlas"}`))
		case "/api/atlas/v2/search/basic":
			_, _ = w.Write([]byte(`{"entities":[{"guid":"g1","typeName":"hive_table","displayText":"sales_fact","attributes":{"name":"sales_fact","qualifiedName":"default.sales_fact@cl1"}}]}`))
		case "/api/atlas/v2/entity/guid/g1":
			_, _ = w.Write([]byte(`{"entity":{"guid":"g1","typeName":"hive_table"},"referredEntities":{"c1":{"typeName":"hive_column","attributes":{"name":"order_id","type":"bigint"}},"c2":{"typeName":"hive_column","attributes":{"name":"amount","type":"double"}}}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	conn := NewConnector(Config{TargetID: "atlas-test", BaseURL: srv.URL})
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "atlas" || meta.Version != "2.3.0" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 1 || structs[0].Name != "sales_fact" {
		t.Fatalf("unexpected structures: %+v", structs)
	}
	fields, err := conn.DiscoverFields(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 2 {
		t.Fatalf("expected 2 fields, got %d", len(fields))
	}
	stats, err := conn.DiscoverStatistics(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStatistics failed: %v", err)
	}
	if len(stats) != 1 {
		t.Fatalf("expected 1 stat, got %d", len(stats))
	}
	users, err := conn.DiscoverUsers(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverUsers failed: %v", err)
	}
	if len(users) != 0 {
		t.Fatalf("expected 0 users, got %d", len(users))
	}
}
