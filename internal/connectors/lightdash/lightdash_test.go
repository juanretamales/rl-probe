package lightdash

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/connectors/restutil"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/health":
			_, _ = w.Write([]byte(`{"results":{"version":"0.1400.0"}}`))
		case "/api/v1/org/projects":
			_, _ = w.Write([]byte(`{"results":[{"projectUuid":"p1","name":"Core BI"}]}`))
		case "/api/v1/projects/p1/dashboards":
			_, _ = w.Write([]byte(`{"results":[{"name":"Executive Overview"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Auth: restutil.AuthConfig{Token: "ld-token"}})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "0.1400.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "Executive Overview" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
}
