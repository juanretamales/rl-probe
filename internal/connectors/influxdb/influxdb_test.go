package influxdb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/connectors/restutil"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Token my-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/health":
			_, _ = w.Write([]byte(`{"status":"pass","version":"2.7.10"}`))
		case "/api/v2/buckets":
			_, _ = w.Write([]byte(`{"buckets":[{"name":"_tasks","type":"system"},{"name":"telemetry","type":"user"}]}`))
		case "/api/v2/users":
			_, _ = w.Write([]byte(`{"users":[{"name":"admin","status":"active"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Auth: restutil.AuthConfig{Token: "my-secret"}})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "2.7.10" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "telemetry" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 4 {
		t.Fatalf("expected 4 fields, got %d, err=%v", len(fields), err)
	}
	users, err := c.DiscoverUsers(ctx, nil)
	if err != nil || len(users) != 1 || users[0].Username != "admin" {
		t.Fatalf("unexpected users: %+v, err=%v", users, err)
	}
}
