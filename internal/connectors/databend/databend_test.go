package databend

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
		switch r.URL.Path {
		case "/v1/health":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/v1/query":
			var body struct {
				SQL string `json:"sql"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			switch {
			case body.SQL == "SELECT 1":
				_, _ = w.Write([]byte(`{"data":[["1"]]}`))
			case body.SQL == "SELECT version()":
				_, _ = w.Write([]byte(`{"data":[["1.2.600"]]}`))
			case strings.Contains(body.SQL, "system.tables"):
				_, _ = w.Write([]byte(`{"data":[["default","events","FUSE"]]}`))
			case strings.Contains(body.SQL, "system.columns"):
				_, _ = w.Write([]byte(`{"data":[["default","events","id","UInt64","NO"]]}`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "1.2.600" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "events" {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 1 {
		t.Fatalf("expected 1 field, got %d, err=%v", len(fields), err)
	}
}
