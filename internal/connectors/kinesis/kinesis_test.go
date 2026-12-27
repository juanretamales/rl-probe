package kinesis

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestKinesisConnector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		switch r.Header.Get("X-Amz-Target") {
		case "Kinesis_20131202.ListStreams":
			_, _ = w.Write([]byte(`{"StreamNames":["clickstream-events"],"HasMoreStreams":false}`))
		case "Kinesis_20131202.DescribeStreamSummary":
			_, _ = w.Write([]byte(`{"StreamDescriptionSummary":{"StreamName":"clickstream-events","StreamStatus":"ACTIVE","OpenShardCount":2}}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID:  "kinesis-test",
		BaseURL:   srv.URL,
		Region:    "us-east-1",
		AccessKey: "test",
		SecretKey: "test",
	})
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "kinesis" || meta.Version != "2013-12-02" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 1 || structs[0].Name != "clickstream-events" {
		t.Fatalf("unexpected structures: %+v", structs)
	}
	fields, err := conn.DiscoverFields(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 4 {
		t.Fatalf("expected 4 fields, got %d", len(fields))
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
