package airflow

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestAirflowConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != "airflow" || p != "airflow" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/version":
			_, _ = w.Write([]byte(`{"version":"2.10.4","git_version":"abc"}`))
		case "/api/v1/dags":
			_, _ = w.Write([]byte(`{
				"dags": [
					{"dag_id": "etl_orders", "description": "Daily orders ETL"},
					{"dag_id": "ml_retrain", "description": "Weekly model retrain"}
				]
			}`))
		case "/api/v1/dags/etl_orders/tasks":
			_, _ = w.Write([]byte(`{
				"tasks": [
					{"task_id": "extract_pg", "operator_name": "PostgresOperator", "downstream_task_ids": ["load_ch"]},
					{"task_id": "load_ch", "operator_name": "ClickHouseOperator", "downstream_task_ids": []}
				]
			}`))
		case "/api/v1/dags/etl_orders/dagRuns":
			_, _ = w.Write([]byte(`{"total_entries": 42}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, User: "airflow", Password: "airflow"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "airflow" || meta.Version != "2.10.4" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 DAGs, got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"tables": []string{"etl_orders"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 tasks, got %+v (err=%v)", fields, err)
	}
	if fields[0].Name != "extract_pg" || fields[0].Type != "PostgresOperator" || fields[0].Description == nil {
		t.Fatalf("unexpected task field: %+v", fields[0])
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 42 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestAirflowConnector_AuthError(t *testing.T) {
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
