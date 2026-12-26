package kafkaconnect

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConnectorDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			_, _ = w.Write([]byte(`{"version":"7.7.0-ccs"}`))
		case "/connectors":
			_, _ = w.Write([]byte(`["postgres-cdc-source"]`))
		case "/connectors/postgres-cdc-source/config":
			_, _ = w.Write([]byte(`{"connector.class":"io.debezium.connector.postgresql.PostgresConnector","topic.prefix":"db"}`))
		case "/connectors/postgres-cdc-source/status":
			_, _ = w.Write([]byte(`{"tasks":[{"id":0,"state":"RUNNING"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	defer c.Close()
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Version != "7.7.0-ccs" {
		t.Fatalf("unexpected meta: %+v, err=%v", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 1 {
		t.Fatalf("unexpected structs: %+v, err=%v", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, nil)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 config keys, got %d, err=%v", len(fields), err)
	}
	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 1 {
		t.Fatalf("unexpected stats: %+v, err=%v", stats, err)
	}
}
