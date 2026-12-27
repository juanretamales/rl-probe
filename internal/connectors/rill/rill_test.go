package rill

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRillConnector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/ping":
			_, _ = w.Write([]byte(`{"version":"0.50.0"}`))
		case "/v1/instances/default/resources":
			_, _ = w.Write([]byte(`{
				"resources": [
					{"meta":{"name":{"kind":"rill.runtime.v1.Model","name":"orders_model"}}},
					{
						"meta":{"name":{"kind":"rill.runtime.v1.MetricsView","name":"orders_metrics"}},
						"metricsView":{"state":{"validSpec":{
							"dimensions":[{"name":"country"}],
							"measures":[{"name":"total_revenue"}]
						}}}
					}
				]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "rill-test",
		BaseURL:  srv.URL,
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
	if meta.Name != "rill" || meta.Version != "0.50.0" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structs))
	}
	fields, err := conn.DiscoverFields(ctx, map[string]any{"tables": []string{"orders_metrics"}})
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 2 {
		t.Fatalf("expected 2 fields for orders_metrics, got %d", len(fields))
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
