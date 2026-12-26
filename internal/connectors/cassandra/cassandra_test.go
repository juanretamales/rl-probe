package cassandra

import (
	"context"
	"errors"
	"testing"

	"rl-probe/internal/domain"
)

type mockCQLClient struct {
	version string
	tables  []tableRow
	columns []columnRow
	stats   []statRow
	err     error
}

func (m *mockCQLClient) Connect(ctx context.Context) error                { return m.err }
func (m *mockCQLClient) Ping(ctx context.Context) error                   { return m.err }
func (m *mockCQLClient) Close() error                                     { return nil }
func (m *mockCQLClient) ReleaseVersion(ctx context.Context) (string, error) { return m.version, m.err }
func (m *mockCQLClient) TablesAndViews(ctx context.Context) ([]tableRow, error) {
	return m.tables, m.err
}
func (m *mockCQLClient) Columns(ctx context.Context) ([]columnRow, error) {
	return m.columns, m.err
}
func (m *mockCQLClient) SizeEstimates(ctx context.Context) ([]statRow, error) {
	return m.stats, m.err
}

func TestCassandraConnector_DiscoveryAndScope(t *testing.T) {
	c := NewConnector(Config{Host: "127.0.0.1", Port: 9042})
	c.client = &mockCQLClient{
		version: "5.0.2",
		tables: []tableRow{
			{Keyspace: "rl_sample", Name: "events", Type: "table", Comment: "Event stream"},
			{Keyspace: "other_ks", Name: "audit", Type: "table"},
		},
		columns: []columnRow{
			{Keyspace: "rl_sample", Table: "events", Name: "tenant_id", Type: "text", Kind: "partition_key"},
			{Keyspace: "rl_sample", Table: "events", Name: "payload", Type: "text", Kind: "regular"},
		},
		stats: []statRow{
			{Keyspace: "rl_sample", Table: "events", Count: 128},
		},
	}

	ctx := context.Background()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "cassandra" || meta.Version != "5.0.2" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	scope := map[string]any{"schemas": []string{"rl_sample"}}
	structs, err := c.DiscoverStructures(ctx, scope)
	if err != nil || len(structs) != 1 || structs[0].Name != "events" {
		t.Fatalf("unexpected structures: %+v (err=%v)", structs, err)
	}

	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || !fields[0].IsPK || fields[0].Nullable || !fields[1].Nullable {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 128 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestCassandraConnector_ConnectivityError(t *testing.T) {
	c := NewConnector(Config{Host: "127.0.0.1"})
	c.client = &mockCQLClient{
		err: domain.NewError(domain.ErrConnectivityError, "cluster unreachable", nil),
	}
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrConnectivityError {
		t.Fatalf("expected ErrConnectivityError, got %v", err)
	}
}
