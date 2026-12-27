package pubsub

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPubSubConnector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/projects/demo-proj/topics":
			_, _ = w.Write([]byte(`{"topics":[{"name":"projects/demo-proj/topics/orders-events"}]}`))
		case "/v1/projects/demo-proj/subscriptions":
			_, _ = w.Write([]byte(`{"subscriptions":[{"name":"projects/demo-proj/subscriptions/orders-sub","topic":"projects/demo-proj/topics/orders-events"}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID:  "pubsub-test",
		BaseURL:   srv.URL,
		ProjectID: "demo-proj",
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
	if meta.Name != "pubsub" || meta.Version != "v1" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}

	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structs))
	}

	fields, err := conn.DiscoverFields(ctx, map[string]any{"tables": []string{"orders-events"}})
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 5 {
		t.Fatalf("expected 5 fields for orders-events, got %d", len(fields))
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
