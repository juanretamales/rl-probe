package duckdb

import (
	"context"
	"strings"
	"testing"
)

type mockRunner struct{}

func (m *mockRunner) RunJSON(ctx context.Context, filePath, sqlQuery string) ([]byte, error) {
	switch {
	case strings.Contains(sqlQuery, "SELECT 1"):
		return []byte(`[{"ok":1}]`), nil
	case strings.Contains(sqlQuery, "version()"):
		return []byte(`[{"version":"v1.1.3"}]`), nil
	case strings.Contains(sqlQuery, "duckdb_views()"):
		return []byte(`[
			{"database_name":"analytics","schema_name":"main","table_name":"orders","table_type":"table"},
			{"database_name":"analytics","schema_name":"main","table_name":"orders_v","table_type":"view"}
		]`), nil
	case strings.Contains(sqlQuery, "duckdb_columns()"):
		return []byte(`[
			{"database_name":"analytics","schema_name":"main","table_name":"orders","column_name":"order_id","data_type":"BIGINT","is_nullable":false,"column_default":null},
			{"database_name":"analytics","schema_name":"main","table_name":"orders","column_name":"total","data_type":"DOUBLE","is_nullable":true,"column_default":"0.0"}
		]`), nil
	case strings.Contains(sqlQuery, "estimated_size"):
		return []byte(`[{"database_name":"analytics","schema_name":"main","table_name":"orders","estimated_size":16044}]`), nil
	default:
		return []byte(`[]`), nil
	}
}

func TestDuckDBConnector_DiscoveryAndScope(t *testing.T) {
	c := NewConnector(Config{FilePath: "analytics.duckdb", Database: "analytics"})
	c.runner = &mockRunner{}
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "duckdb" || meta.Version != "v1.1.3" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 structures, got %+v (err=%v)", structs, err)
	}

	scope := map[string]any{"tables": []string{"orders"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || fields[0].Nullable || !fields[1].Nullable {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 16044 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

type fieldCheck interface{}
var _ fieldCheck = nil
