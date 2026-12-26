package dagster

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Query string `json:"query"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch {
		case strings.Contains(body.Query, "version"):
			_, _ = w.Write([]byte(`{"data":{"version":"1.9.0"}}`))
		case strings.Contains(body.Query, "repositoriesOrError"):
			_, _ = w.Write([]byte(`{"data":{"repositoriesOrError":{"nodes":[{"name":"analytics_repo","pipelines":[{"name":"etl_daily"}]}]}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "1.9.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "etl_daily" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
}
