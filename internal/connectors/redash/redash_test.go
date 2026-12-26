package redash

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/connectors/restutil"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Key api-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/session":
			_, _ = w.Write([]byte(`{"client_config":{"version":"24.0.0"}}`))
		case "/api/dashboards":
			_, _ = w.Write([]byte(`{"results":[{"name":"Sales KPI","slug":"sales-kpi"}]}`))
		case "/api/queries":
			_, _ = w.Write([]byte(`{"results":[{"name":"Daily Revenue"}]}`))
		case "/api/users":
			_, _ = w.Write([]byte(`{"results":[{"email":"analyst@rl.local","name":"Analyst"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Auth: restutil.AuthConfig{Token: "api-key"}})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "24.0.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 structs, got %d, err=%v", len(structs), err)
	}
	users, err := c.DiscoverUsers(ctx, nil)
	if err != nil || len(users) != 1 {
		t.Fatalf("expected 1 user, got %d, err=%v", len(users), err)
	}
}
