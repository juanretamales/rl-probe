package athena

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAthenaConnector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		switch r.Header.Get("X-Amz-Target") {
		case "AmazonAthena.ListDataCatalogs":
			_, _ = w.Write([]byte(`{"DataCatalogsSummary":[{"CatalogName":"AwsDataCatalog","Type":"GLUE"}]}`))
		case "AmazonAthena.ListDatabases":
			_, _ = w.Write([]byte(`{"DatabaseList":[{"Name":"analytics"}]}`))
		case "AmazonAthena.ListTableMetadata":
			_, _ = w.Write([]byte(`{"TableMetadataList":[{"Name":"orders","TableType":"EXTERNAL_TABLE","Columns":[{"Name":"id","Type":"bigint"},{"Name":"amount","Type":"double"}]}]}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	conn := NewConnector(Config{TargetID: "athena-test", BaseURL: srv.URL, AccessKey: "test", SecretKey: "test"})
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "athena" {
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
