package superset

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestSupersetConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/security/login" {
			_, _ = w.Write([]byte(`{"access_token":"superset_jwt_123"}`))
			return
		}
		if r.Header.Get("Authorization") != "Bearer superset_jwt_123" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/v1/dataset/":
			_, _ = w.Write([]byte(`{"result":[{"id":5,"table_name":"sales_orders","description":"Orders dataset"}]}`))
		case "/api/v1/dashboard/":
			_, _ = w.Write([]byte(`{"result":[{"id":1,"dashboard_title":"Sales Overview"}]}`))
		case "/api/v1/chart/":
			_, _ = w.Write([]byte(`{"result":[{"id":2,"slice_name":"Revenue Trend","viz_type":"echarts_timeseries_line","description":"Monthly trend"}]}`))
		case "/api/v1/dataset/5":
			_, _ = w.Write([]byte(`{
				"result": {
					"id": 5,
					"table_name": "sales_orders",
					"columns": [
						{"column_name": "order_id", "type": "BIGINT", "description": "Order ID"},
						{"column_name": "total_amount", "type": "NUMERIC(10,2)", "description": ""}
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
	if err != nil || meta.Name != "superset" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 3 {
		t.Fatalf("expected 3 structures (1 chart + 1 dashboard + 1 dataset), got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"datasets"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || fields[0].Name != "order_id" || fields[1].Type != "NUMERIC(10,2)" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 2 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestSupersetConnector_AuthError(t *testing.T) {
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
