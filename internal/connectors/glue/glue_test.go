package glue

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGlueConnector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		switch r.Header.Get("X-Amz-Target") {
		case "AWSGlue.GetDatabases":
			_, _ = w.Write([]byte(`{"DatabaseList":[{"Name":"analytics"}]}`))
		case "AWSGlue.GetTables":
			_, _ = w.Write([]byte(`{"TableList":[{"Name":"events","TableType":"EXTERNAL_TABLE","Parameters":{"numRows":"42"},"StorageDescriptor":{"Columns":[{"Name":"id","Type":"bigint"},{"Name":"event","Type":"string"}]},"PartitionKeys":[{"Name":"dt","Type":"string"}]}]}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	conn := NewConnector(Config{TargetID: "glue-test", BaseURL: srv.URL, AccessKey: "test", SecretKey: "test"})
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "glue" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 1 || structs[0].Name != "events" {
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
	if len(stats) != 1 || stats[0].RowCount != 42 {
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
