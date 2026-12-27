package nifi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestNiFiConnector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/nifi-api/system-diagnostics":
			_, _ = w.Write([]byte(`{"systemDiagnostics":{"aggregateSnapshot":{"versionInfo":{"niFiVersion":"1.28.1"}}}}`))
		case "/nifi-api/flow/process-groups/root":
			_, _ = w.Write([]byte(`{
				"processGroupFlow": {
					"id": "root-id",
					"breadcrumb": {"breadcrumb": {"name": "NiFi Flow"}},
					"flow": {
						"processGroups": [{"id": "pg-1", "component": {"id": "pg-1", "name": "ingest-pg"}, "status": {"aggregateSnapshot": {"flowFilesQueued": 12}}}],
						"processors": [{"id": "proc-1", "component": {"id": "proc-1", "name": "GetFile", "type": "org.apache.nifi.processors.standard.GetFile"}, "status": {"aggregateSnapshot": {"flowFilesIn": 5}}}]
					}
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "nifi-test",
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
	if meta.Name != "nifi" || meta.Version != "1.28.1" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}

	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structs))
	}

	fields, err := conn.DiscoverFields(ctx, map[string]any{"tables": []string{"ingest-pg"}})
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 5 {
		t.Fatalf("expected 5 fields, got %d", len(fields))
	}

	stats, err := conn.DiscoverStatistics(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStatistics failed: %v", err)
	}
	if len(stats) != 2 || stats[0].RowCount != 12 {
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
