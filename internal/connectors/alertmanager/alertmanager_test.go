package alertmanager

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/status":
			_, _ = w.Write([]byte(`{"versionInfo":{"version":"0.27.0"}}`))
		case "/api/v2/receivers":
			_, _ = w.Write([]byte(`[{"name":"pagerduty"},{"name":"slack-ops"}]`))
		case "/api/v2/alerts":
			_, _ = w.Write([]byte(`[{"receivers":[{"name":"slack-ops"}]}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "0.27.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 receivers, got %d, err=%v", len(structs), err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 8 {
		t.Fatalf("expected 8 fields, got %d, err=%v", len(fields), err)
	}
	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 2 {
		t.Fatalf("expected 2 stats, got %d, err=%v", len(stats), err)
	}
}
