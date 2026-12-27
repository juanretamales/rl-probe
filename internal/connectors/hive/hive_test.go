package hive

import (
	"context"
	"strings"
	"testing"
)

type mockCursor struct {
	rows [][]any
	idx  int
	err  error
}

func (m *mockCursor) Exec(_ context.Context, query string) {
	m.idx = 0
	q := strings.ToUpper(strings.TrimSpace(query))
	switch {
	case q == "SELECT 1":
		m.rows = [][]any{{int64(1)}}
	case q == "SELECT VERSION()":
		m.rows = [][]any{{"4.0.0"}}
	case q == "SHOW DATABASES":
		m.rows = [][]any{{"rl_sample"}}
	case strings.HasPrefix(q, "SHOW TABLES"):
		m.rows = [][]any{{"orders"}}
	case strings.HasPrefix(q, "DESCRIBE"):
		m.rows = [][]any{
			{"id", "bigint", ""},
			{"customer", "string", ""},
			{"total", "double", ""},
		}
	case strings.HasPrefix(q, "SELECT COUNT(*)"):
		m.rows = [][]any{{int64(2)}}
	default:
		m.rows = nil
	}
}

func (m *mockCursor) Err() error { return m.err }

func (m *mockCursor) HasMore(_ context.Context) bool {
	return m.idx < len(m.rows)
}

func (m *mockCursor) FetchOne(_ context.Context, dest ...interface{}) {
	if m.idx >= len(m.rows) {
		return
	}
	row := m.rows[m.idx]
	m.idx++
	for i := range dest {
		if i >= len(row) {
			break
		}
		switch ptr := dest[i].(type) {
		case *string:
			*ptr = row[i].(string)
		case *int64:
			*ptr = row[i].(int64)
		}
	}
}

func (m *mockCursor) Close() {}

type mockConn struct{}

func (m *mockConn) Cursor() cursorIface { return &mockCursor{} }
func (m *mockConn) Close() error        { return nil }

func TestHiveConnector(t *testing.T) {
	conn := NewConnector(Config{TargetID: "hive-test"})
	conn.dialFn = func() (connIface, error) { return &mockConn{}, nil }
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "hive" || meta.Version != "4.0.0" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 1 || structs[0].Name != "orders" {
		t.Fatalf("unexpected structures: %+v", structs)
	}
	fields, err := conn.DiscoverFields(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 3 {
		t.Fatalf("expected 3 fields, got %d", len(fields))
	}
	stats, err := conn.DiscoverStatistics(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStatistics failed: %v", err)
	}
	if len(stats) != 1 || stats[0].RowCount != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	users, err := conn.DiscoverUsers(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverUsers failed: %v", err)
	}
	if len(users) != 0 {
		t.Fatalf("expected 0 users, got %d", len(users))
	}
}
