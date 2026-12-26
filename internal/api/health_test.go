package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/api"
)

func TestLiveHandler_ReturnsOK(t *testing.T) {
	handler := api.LiveHandler()

	req := httptest.NewRequest(http.MethodGet, "/v1/health/live", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected status 200 OK, got %d", rr.Code)
	}

	if ct := rr.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}

	var resp api.HealthResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode JSON response: %v", err)
	}

	if resp.Status != "ok" {
		t.Errorf("expected status %q, got %q", "ok", resp.Status)
	}
}

func TestReadyHandler_ReturnsReady(t *testing.T) {
	handler := api.ReadyHandler()

	req := httptest.NewRequest(http.MethodGet, "/v1/health/ready", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected status 200 OK, got %d", rr.Code)
	}

	if ct := rr.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}

	var resp api.HealthResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode JSON response: %v", err)
	}

	if resp.Status != "ready" {
		t.Errorf("expected status %q, got %q", "ready", resp.Status)
	}
}

func TestHealthHandlers_MethodNotAllowed(t *testing.T) {
	handlers := []struct {
		name string
		h    http.Handler
		path string
	}{
		{"live", api.LiveHandler(), "/v1/health/live"},
		{"ready", api.ReadyHandler(), "/v1/health/ready"},
	}

	for _, tc := range handlers {
		for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
			t.Run(tc.name+"_"+method, func(t *testing.T) {
				req := httptest.NewRequest(method, tc.path, nil)
				rr := httptest.NewRecorder()
				tc.h.ServeHTTP(rr, req)

				if rr.Code != http.StatusMethodNotAllowed {
					t.Errorf("expected 405 for %s %s, got %d", method, tc.path, rr.Code)
				}
			})
		}
	}
}
