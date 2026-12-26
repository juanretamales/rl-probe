package grafana

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestGrafanaConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != "admin" || p != "admin" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/health":
			_, _ = w.Write([]byte(`{"database":"ok","version":"11.3.1"}`))
		case "/api/datasources":
			_, _ = w.Write([]byte(`[{"name":"Prometheus-Local","type":"prometheus","access":"proxy","isDefault":true}]`))
		case "/api/search":
			_, _ = w.Write([]byte(`[{"uid":"dash-1","title":"Node Exporter Metrics"}]`))
		case "/api/dashboards/uid/dash-1":
			_, _ = w.Write([]byte(`{
				"dashboard": {
					"title": "Node Exporter Metrics",
					"panels": [
						{"title": "CPU Usage", "type": "timeseries"},
						{"title": "Memory Free", "type": "gauge"}
					]
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, User: "admin", Password: "admin"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "grafana" || meta.Version != "11.3.1" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 structures (1 dashboard + 1 datasource), got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"dashboards"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || fields[0].Name != "CPU Usage" || fields[0].Type != "timeseries" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 2 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestGrafanaConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
