package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"rl-probe/internal/api"
	"rl-probe/internal/config"
	"rl-probe/internal/observability"
)

type apiMockPinger struct {
	err error
}

func (p *apiMockPinger) Ping(ctx context.Context) error {
	return p.err
}

func TestMetricsHandler_GetHappyPath(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	poller := observability.NewPoller(storage)
	defer poller.Stop()

	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{ID: "pg-prod", Connector: "postgresql"},
		},
	}

	records := []observability.MetricRecord{
		{Timestamp: "2026-07-25T10:00:00Z", TargetID: "pg-prod", IsUp: true, LatencyMs: 4.2},
		{Timestamp: "2026-07-25T10:00:30Z", TargetID: "pg-prod", IsUp: true, LatencyMs: 3.8},
		{Timestamp: "2026-07-25T10:01:00Z", TargetID: "pg-prod", IsUp: false, LatencyMs: 5000.0, Error: "timeout"},
		{Timestamp: "2026-07-25T10:01:30Z", TargetID: "pg-prod", IsUp: true, LatencyMs: 5.1},
	}
	for _, r := range records {
		if err := storage.Write(r); err != nil {
			t.Fatalf("failed to seed metric record: %v", err)
		}
	}

	handler := api.MetricsHandler(storage, poller, cfg)
	req := httptest.NewRequest(http.MethodGet, "/v1/targets/pg-prod/metrics?date=20260725", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rr.Code, rr.Body.String())
	}

	var resp api.MetricsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode MetricsResponse: %v", err)
	}

	if resp.TargetID != "pg-prod" {
		t.Errorf("expected target_id pg-prod, got %q", resp.TargetID)
	}
	if resp.Date != "20260725" {
		t.Errorf("expected date 20260725, got %q", resp.Date)
	}
	if resp.TotalSamples != 4 {
		t.Errorf("expected total_samples 4, got %d", resp.TotalSamples)
	}
	if resp.Uptime != 75.0 {
		t.Errorf("expected uptime 75.0, got %f", resp.Uptime)
	}
	if len(resp.Samples) != 4 {
		t.Fatalf("expected 4 samples, got %d", len(resp.Samples))
	}
	if resp.Samples[2].Error != "timeout" || resp.Samples[2].IsUp {
		t.Errorf("expected sample[2] to be down with timeout error, got %+v", resp.Samples[2])
	}
}

func TestMetricsHandler_GetNoSamplesAndDefaultTodayDate(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	poller := observability.NewPoller(storage)
	defer poller.Stop()

	cfg := &config.Config{
		Targets: []config.TargetConfig{{ID: "pg-empty"}},
	}
	handler := api.MetricsHandler(storage, poller, cfg)

	today := time.Now().UTC().Format("20060102")
	req := httptest.NewRequest(http.MethodGet, "/v1/targets/pg-empty/metrics", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rr.Code)
	}

	var resp api.MetricsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode MetricsResponse: %v", err)
	}

	if resp.Date != today {
		t.Errorf("expected default today date %q, got %q", today, resp.Date)
	}
	if resp.Uptime != 0.0 || resp.TotalSamples != 0 {
		t.Errorf("expected 0 uptime and 0 samples, got uptime=%f samples=%d", resp.Uptime, resp.TotalSamples)
	}
	if resp.Samples == nil {
		t.Errorf("expected non-nil empty samples slice")
	}
}

func TestMetricsHandler_RoutingAndErrors(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	poller := observability.NewPoller(storage)
	defer poller.Stop()

	cfg := &config.Config{
		Targets: []config.TargetConfig{{ID: "pg-prod"}},
	}
	handler := api.MetricsHandler(storage, poller, cfg)

	tests := []struct {
		name       string
		method     string
		path       string
		wantStatus int
	}{
		{"MissingTargetID", http.MethodGet, "/v1/targets/", http.StatusBadRequest},
		{"UnknownTarget", http.MethodGet, "/v1/targets/ghost/metrics", http.StatusNotFound},
		{"PostOnMetrics", http.MethodPost, "/v1/targets/pg-prod/metrics", http.StatusMethodNotAllowed},
		{"PutOnMetrics", http.MethodPut, "/v1/targets/pg-prod/metrics", http.StatusMethodNotAllowed},
		{"DeleteOnMetrics", http.MethodDelete, "/v1/targets/pg-prod/metrics", http.StatusMethodNotAllowed},
		{"InvalidSubresource", http.MethodGet, "/v1/targets/pg-prod/other", http.StatusMethodNotAllowed},
		{"ExtraPathSegment", http.MethodGet, "/v1/targets/pg-prod/metrics/extra", http.StatusMethodNotAllowed},
		{"GetOnMonitoring", http.MethodGet, "/v1/targets/pg-prod/monitoring", http.StatusMethodNotAllowed},
		{"PostOnMonitoring", http.MethodPost, "/v1/targets/pg-prod/monitoring", http.StatusMethodNotAllowed},
		{"DeleteOnMonitoring", http.MethodDelete, "/v1/targets/pg-prod/monitoring", http.StatusMethodNotAllowed},
		{"InvalidDatePathTraversal", http.MethodGet, "/v1/targets/pg-prod/metrics?date=../../etc/passwd", http.StatusBadRequest},
		{"InvalidDateFormat", http.MethodGet, "/v1/targets/pg-prod/metrics?date=2026-07-25", http.StatusBadRequest},
		{"InvalidCalendarDate", http.MethodGet, "/v1/targets/pg-prod/metrics?date=20261301", http.StatusBadRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)

			if rr.Code != tc.wantStatus {
				t.Errorf("expected status %d, got %d (body: %s)", tc.wantStatus, rr.Code, rr.Body.String())
			}
		})
	}
}

func TestMetricsHandler_PutMonitoring(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	poller := observability.NewPoller(storage)
	defer poller.Stop()

	poller.RegisterTarget("pg-prod", &apiMockPinger{}, config.MonitoringConfig{
		Enabled:       false,
		Interval:      "30s",
		RetentionDays: 7,
	})

	cfg := &config.Config{
		Targets: []config.TargetConfig{{ID: "pg-prod"}},
	}
	handler := api.MetricsHandler(storage, poller, cfg)

	t.Run("EnableAndDisableSuccess", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/v1/targets/pg-prod/monitoring", bytes.NewBufferString(`{"enabled":true,"interval":"10s"}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200 OK enabling monitoring, got %d: %s", rr.Code, rr.Body.String())
		}

		var resp map[string]string
		if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
			t.Fatalf("failed to parse JSON response: %v", err)
		}
		if resp["message"] == "" {
			t.Error("expected non-empty confirmation message")
		}

		// Disable cleanly
		reqDisable := httptest.NewRequest(http.MethodPut, "/v1/targets/pg-prod/monitoring", bytes.NewBufferString(`{"enabled":false,"interval":"10s"}`))
		rrDisable := httptest.NewRecorder()
		handler.ServeHTTP(rrDisable, reqDisable)
		if rrDisable.Code != http.StatusOK {
			t.Fatalf("expected 200 OK disabling monitoring, got %d", rrDisable.Code)
		}
	})

	t.Run("InvalidJSON", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/v1/targets/pg-prod/monitoring", bytes.NewBufferString(`{bad-json`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request, got %d", rr.Code)
		}
	})

	t.Run("UnknownFieldRejected", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/v1/targets/pg-prod/monitoring", bytes.NewBufferString(`{"enabled":true,"interval":"10s","extra":1}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request for unknown field, got %d", rr.Code)
		}
	})

	t.Run("UnregisteredTarget", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/v1/targets/unknown-target/monitoring", bytes.NewBufferString(`{"enabled":true,"interval":"10s"}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		// Production currently maps poller.UpdateConfig error to 500 Internal Server Error.
		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 Internal Server Error for unregistered target, got %d", rr.Code)
		}
	})
}
