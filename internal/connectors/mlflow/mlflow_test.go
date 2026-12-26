package mlflow

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/domain"
)

func TestMLflow_Discovery_WithPaginationAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("expected GET, got %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/2.0/mlflow/registered-models/search":
			_, _ = w.Write([]byte(`{
				"registered_models": [
					{
						"name": "fraud_detector",
						"description": "Fraud risk scorer",
						"tags": [{"key": "owner", "value": "risk-ml"}]
					},
					{
						"name": "churn_predictor",
						"description": "Customer churn",
						"tags": [{"key": "owner", "value": "growth"}]
					}
				]
			}`))
		case "/api/2.0/mlflow/model-versions/search":
			pageToken := r.URL.Query().Get("page_token")
			if pageToken == "" {
				_, _ = w.Write([]byte(`{
					"model_versions": [
						{
							"name": "fraud_detector",
							"version": "1",
							"current_stage": "Archived",
							"source": "s3://mlflow/1/m1",
							"run_id": "run-1",
							"status": "READY",
							"tags": [{"key": "framework", "value": "sklearn"}]
						}
					],
					"next_page_token": "page2"
				}`))
				return
			}
			_, _ = w.Write([]byte(`{
				"model_versions": [
					{
						"name": "fraud_detector",
						"version": "2",
						"current_stage": "Production",
						"description": "XGBoost tuned",
						"source": "s3://mlflow/1/m2",
						"run_id": "run-2",
						"status": "READY",
						"tags": [{"key": "framework", "value": "xgboost"}]
					},
					{
						"name": "churn_predictor",
						"version": "1",
						"current_stage": "Staging",
						"source": "s3://mlflow/2/m1",
						"run_id": "run-3",
						"status": "READY"
					}
				]
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "mlflow-prod",
		BaseURL:  srv.URL,
		Database: "mlflow_registry",
	})
	defer conn.Close()

	ctx := context.Background()
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "mlflow" {
		t.Errorf("expected meta.Name=mlflow, got %s", meta.Name)
	}

	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 3 {
		t.Fatalf("expected 3 model versions across pages, got %d", len(structs))
	}
	if structs[0].Type != "model_version" || structs[0].Database != "mlflow_registry" {
		t.Errorf("unexpected structure: %+v", structs[0])
	}

	// Scope filter to fraud_detector:v2
	fields, err := conn.DiscoverFields(ctx, map[string]any{
		"schemas": []string{"fraud_detector"},
		"tables":  []string{"fraud_detector:v2"},
	})
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 6 {
		t.Fatalf("expected 6 fields for fraud_detector:v2, got %d", len(fields))
	}
	fieldMap := map[string]string{}
	for _, f := range fields {
		if f.DefaultValue != nil {
			fieldMap[f.Name] = *f.DefaultValue
		}
	}
	if fieldMap["version"] != "2" || fieldMap["current_stage"] != "Production" || fieldMap["run_id"] != "run-2" {
		t.Errorf("unexpected field values: %+v", fieldMap)
	}
	var tags map[string]string
	if err := json.Unmarshal([]byte(fieldMap["tags"]), &tags); err != nil {
		t.Fatalf("expected valid JSON tags, got %q: %v", fieldMap["tags"], err)
	}
	if tags["owner"] != "risk-ml" || tags["framework"] != "xgboost" {
		t.Errorf("unexpected merged tags: %+v", tags)
	}
}

func TestMLflow_ContextCancellationAndErrorHygiene(t *testing.T) {
	secret := "mlflow-secret-token-999"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "mlflow",
		BaseURL:  srv.URL,
		Token:    secret,
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := conn.Ping(ctx)
	if err == nil {
		t.Fatal("expected error on canceled context")
	}
	probeErr, ok := err.(*domain.ProbeError)
	if !ok {
		t.Fatalf("expected *domain.ProbeError, got %T", err)
	}
	if strings.Contains(probeErr.Error(), secret) {
		t.Fatal("error leaked secret token")
	}
}
