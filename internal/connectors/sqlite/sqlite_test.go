package sqlite

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestSQLiteConnector_DiscoveryAndScope(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sample.sqlite")

	// Create sample database
	rw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open rw sqlite: %v", err)
	}
	_, err = rw.Exec(`
		CREATE TABLE categories (
			category_id INTEGER PRIMARY KEY,
			name TEXT NOT NULL UNIQUE
		);
		CREATE TABLE products (
			product_id INTEGER PRIMARY KEY,
			category_id INTEGER NOT NULL REFERENCES categories(category_id),
			title TEXT NOT NULL,
			price REAL DEFAULT 9.99
		);
		CREATE VIEW v_products AS SELECT product_id, title FROM products;
	`)
	if err != nil {
		t.Fatalf("seed sqlite: %v", err)
	}
	_ = rw.Close()

	// Open strictly read-only
	ro, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=query_only(1)")
	if err != nil {
		t.Fatalf("open ro sqlite: %v", err)
	}
	defer ro.Close()

	c := NewConnector(ro, "sample", dbPath)
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "sqlite" || meta.Version == "" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 3 {
		t.Fatalf("expected 3 structures (2 tables + 1 view), got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"tables": []string{"products"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 4 {
		t.Fatalf("expected 4 fields on products, got %+v (err=%v)", fields, err)
	}
	if !fields[0].IsPK || !fields[1].IsFK || fields[1].ReferencedTable == nil || *fields[1].ReferencedTable != "categories" {
		t.Fatalf("expected PK on product_id and FK to categories, got %+v", fields)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].Size <= 0 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}

	users, err := c.DiscoverUsers(ctx, nil)
	if err != nil || len(users) != 0 {
		t.Fatalf("expected 0 users, got %+v (err=%v)", users, err)
	}
}
