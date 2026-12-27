package sagemaker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSageMakerConnector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		switch r.Header.Get("X-Amz-Target") {
		case "SageMaker.ListModels":
			_, _ = w.Write([]byte(`{"Models":[{"ModelName":"churn-xgb"}]}`))
		case "SageMaker.ListFeatureGroups":
			_, _ = w.Write([]byte(`{"FeatureGroupSummaries":[{"FeatureGroupName":"user-features"}]}`))
		case "SageMaker.DescribeFeatureGroup":
			_, _ = w.Write([]byte(`{"FeatureDefinitions":[{"FeatureName":"user_id","FeatureType":"Integral"},{"FeatureName":"ltv","FeatureType":"Fractional"}]}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	conn := NewConnector(Config{TargetID: "sm-test", BaseURL: srv.URL, AccessKey: "test", SecretKey: "test"})
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "sagemaker" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structs))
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
	if len(stats) != 2 {
		t.Fatalf("expected 2 stats, got %d", len(stats))
	}
	users, err := conn.DiscoverUsers(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverUsers failed: %v", err)
	}
	if len(users) != 0 {
		t.Fatalf("expected 0 users, got %d", len(users))
	}
}
