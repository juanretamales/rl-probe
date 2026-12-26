package ducklake

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestDuckLakeConnector_DiscoveryAndScope(t *testing.T) {
	catPath := filepath.Join(t.TempDir(), "lake.ducklake")

	rw, err := sql.Open("sqlite", catPath)
	if err != nil {
		t.Fatalf("open rw ducklake catalog: %v", err)
	}
	_, err = rw.Exec(`
		CREATE TABLE ducklake_metadata (key TEXT PRIMARY KEY, value TEXT);
		CREATE TABLE ducklake_schema (schema_id INT PRIMARY KEY, schema_name TEXT, end_snapshot INT);
		CREATE TABLE ducklake_table (table_id INT PRIMARY KEY, schema_id INT, table_name TEXT, end_snapshot INT);
		CREATE TABLE ducklake_column (column_id INT PRIMARY KEY, table_id INT, column_name TEXT, column_type TEXT, nulls_allowed INT, end_snapshot INT);
		CREATE TABLE ducklake_table_stats (table_id INT PRIMARY KEY, record_count INT, file_size_bytes INT);

		INSERT INTO ducklake_metadata VALUES ('version', '0.2');
		INSERT INTO ducklake_schema VALUES (1, 'main', NULL), (2, 'bronze', NULL);
		INSERT INTO ducklake_table VALUES (10, 1, 'orders', NULL), (11, 2, 'raw_events', NULL), (12, 1, 'old_dropped', 5);
		INSERT INTO ducklake_column VALUES
			(1, 10, 'order_id', 'BIGINT', 0, NULL),
			(2, 10, 'amount', 'DECIMAL(10,2)', 1, NULL),
			(3, 11, 'payload', 'JSON', 1, NULL);
		INSERT INTO ducklake_table_stats VALUES (10, 16044, 524288), (11, 50000, 2097152);
	`)
	if err != nil {
		t.Fatalf("seed ducklake catalog: %v", err)
	}
	_ = rw.Close()

	ro, err := sql.Open("sqlite", "file:"+catPath+"?mode=ro&_pragma=query_only(1)")
	if err != nil {
		t.Fatalf("open ro ducklake catalog: %v", err)
	}
	defer ro.Close()

	c := NewConnector(ro, "lakehouse")
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "ducklake" || meta.Version != "0.2" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 active ducklake tables (excluding dropped snapshot), got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"main"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || fields[0].Nullable || !fields[1].Nullable {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 16044 || stats[0].Size != 524288 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}
