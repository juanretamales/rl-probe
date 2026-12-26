package pinot

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			_, _ = w.Write([]byte(`OK`))
		case "/version":
			_, _ = w.Write([]byte(`{"pinot-controller":"1.2.0"}`))
		case "/tables":
			_, _ = w.Write([]byte(`{"tables":["airlineStats"]}`))
		case "/schemas/airlineStats":
			_, _ = w.Write([]byte(`{"dimensionFieldSpecs":[{"name":"Carrier","dataType":"STRING"}],"metricFieldSpecs":[{"name":"Flights","dataType":"INT"}]}`))
		case "/tables/airlineStats/size":
			_, _ = w.Write([]byte(`{"reportedSizeInBytes":4096}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "1.2.0" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 fields, got %d, err=%v", len(fields), err)
	}
	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 1 || stats[0].Size != 4096 {
		t.Fatalf("unexpected stats: %+v, err=%v", stats, err)
	}
}
