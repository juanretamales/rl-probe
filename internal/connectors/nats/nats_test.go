package nats

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestNATSConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/healthz":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/varz":
			_, _ = w.Write([]byte(`{"version":"2.10.22"}`))
		case "/jsz":
			_, _ = w.Write([]byte(`{
				"account_details": [{
					"name": "$G",
					"streams": [{
						"name": "ORDERS",
						"config": {"subjects": ["orders.>"], "storage": "file"},
						"state": {"messages": 250, "bytes": 40960}
					}]
				}]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "nats" || meta.Version != "2.10.22" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 || structs[0].Name != "ORDERS" || structs[0].Type != "stream" {
		t.Fatalf("unexpected structures: %+v (err=%v)", structs, err)
	}

	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 1 || fields[0].Name != "subject:orders.>" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 250 || stats[0].Size != 40960 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}
