package celery

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestCeleryConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/workers" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"celery@worker-1": {
				"status": true,
				"registered": ["celery.chord_unlock", "orders.process_payment", "emails.send_receipt"],
				"active_queues": [{"name": "default"}, {"name": "payments"}],
				"stats": {"total": {"orders.process_payment": 140, "emails.send_receipt": 85}}
			}
		}`))
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "celery" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	// 1 worker + 2 tasks (excluding celery.*) + 2 queues = 5 structures
	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 5 {
		t.Fatalf("expected 5 structures, got %+v (err=%v)", allStructs, err)
	}

	taskScope := map[string]any{"schemas": []string{"tasks"}}
	fields, err := c.DiscoverFields(ctx, taskScope)
	if err != nil || len(fields) != 6 {
		t.Fatalf("expected 6 task fields (3 per task), got %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, taskScope)
	if err != nil || len(stats) != 2 || stats[1].RowCount != 140 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestCeleryConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
