package prometheus

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestPrometheusConnector_ServerDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/-/ready":
			_, _ = w.Write([]byte("Prometheus Server is Ready."))
		case "/api/v1/status/buildinfo":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"version":"2.55.1"}}`))
		case "/api/v1/metadata":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"status":"success",
				"data":{
					"node_cpu_seconds_total":[{"type":"counter","help":"Seconds the cpus spent in each mode."}],
					"go_goroutines":[{"type":"gauge","help":"Number of goroutines."}]
				}
			}`))
		case "/api/v1/targets":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"activeTargets":[{"labels":{"job":"node_exporter"}}]}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{Mode: "prometheus", BaseURL: srv.URL})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "prometheus" || meta.Version != "2.55.1" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 3 {
		t.Fatalf("expected 3 structures (go, node + job node_exporter), got %+v (err=%v)", structs, err)
	}

	scope := map[string]any{"tables": []string{"node"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 1 || fields[0].Name != "node_cpu_seconds_total" || fields[0].Type != "counter" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 1 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestPrometheusConnector_ExporterMode(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`
# HELP node_memory_MemFree_bytes Free memory
# TYPE node_memory_MemFree_bytes gauge
node_memory_MemFree_bytes 1048576
# HELP process_cpu_seconds_total Total user and system CPU time
# TYPE process_cpu_seconds_total counter
process_cpu_seconds_total 12.5
`))
	}))
	defer srv.Close()

	c := NewConnector(Config{Mode: "exporter", BaseURL: srv.URL})
	ctx := context.Background()

	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "prometheus_exporter" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}
	structs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 metric families, got %+v (err=%v)", structs, err)
	}
	fields, err := c.DiscoverFields(ctx, map[string]any{"tables": []string{"node"}})
	if err != nil || len(fields) != 1 || fields[0].Name != "node_memory_MemFree_bytes" {
		t.Fatalf("unexpected exporter fields: %+v (err=%v)", fields, err)
	}
}

func TestPrometheusConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewConnector(Config{Mode: "prometheus", BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
