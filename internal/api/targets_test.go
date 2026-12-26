package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/api"
	"rl-probe/internal/config"
	"rl-probe/internal/domain"
	"rl-probe/internal/policy"
)

func TestTargetsHandler_HappyPathAndNoSecrets(t *testing.T) {
	cfg := &config.Config{
		Probe: config.ProbeConfig{ID: "probe-test-01"},
		Targets: []config.TargetConfig{
			{
				ID:          "pg-prod",
				Connector:   "postgresql",
				Host:        "internal-db-host.corp.local",
				Port:        5432,
				Database:    "finance_db",
				User:        "ro_audit_user",
				Password:    "UltraSecretPassword123!",
				PasswordEnv: "PG_PROD_PASS",
				Scope: config.ScopeConfig{
					Mode: "restricted",
					Schemas: config.ResourceFilter{
						Allow: []string{"public", "reporting"},
					},
				},
				Capabilities: config.CapabilitiesConfig{
					Metadata:   true,
					Structures: true,
					Fields:     true,
					Users:      false,
				},
			},
			{
				ID:          "ora-core",
				Connector:   "oracle",
				Host:        "oracle-internal.corp.local",
				Port:        1521,
				ServiceName: "ORCLPDB1",
				User:        "ora_reader",
				Password:    "AnotherSecret456!",
				Scope: config.ScopeConfig{
					Mode: "unrestricted",
				},
				Capabilities: config.CapabilitiesConfig{
					Metadata: true,
					Users:    true,
				},
			},
		},
	}

	engine := policy.NewEngine(cfg)
	handler := api.TargetsHandler(engine)

	req := httptest.NewRequest(http.MethodGet, "/v1/targets", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected status 200 OK, got %d", rr.Code)
	}

	if ct := rr.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}

	rawBody := rr.Body.String()
	forbiddenLeaks := []string{
		"UltraSecretPassword123!",
		"AnotherSecret456!",
		"PG_PROD_PASS",
		"internal-db-host.corp.local",
		"oracle-internal.corp.local",
		"ro_audit_user",
		"ora_reader",
		"password",
	}
	for _, secret := range forbiddenLeaks {
		if strings.Contains(strings.ToLower(rawBody), strings.ToLower(secret)) {
			t.Errorf("GET /v1/targets leaked forbidden value %q in response: %s", secret, rawBody)
		}
	}

	var payload struct {
		Targets []domain.TargetResponse `json:"targets"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &payload); err != nil {
		t.Fatalf("failed to decode JSON response: %v", err)
	}

	if len(payload.Targets) != 2 {
		t.Fatalf("expected 2 targets, got %d", len(payload.Targets))
	}

	if payload.Targets[0].ID != "pg-prod" || payload.Targets[0].Connector != "postgresql" {
		t.Errorf("unexpected first target: %+v", payload.Targets[0])
	}
	if len(payload.Targets[0].Capabilities) != 3 {
		t.Errorf("expected 3 capabilities for pg-prod, got %v", payload.Targets[0].Capabilities)
	}
	if payload.Targets[1].ID != "ora-core" || payload.Targets[1].Connector != "oracle" {
		t.Errorf("unexpected second target: %+v", payload.Targets[1])
	}
}

func TestTargetsHandler_MethodNotAllowed(t *testing.T) {
	engine := policy.NewEngine(&config.Config{})
	handler := api.TargetsHandler(engine)

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			req := httptest.NewRequest(method, "/v1/targets", nil)
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)

			if rr.Code != http.StatusMethodNotAllowed {
				t.Errorf("expected 405 Method Not Allowed for %s, got %d", method, rr.Code)
			}
		})
	}
}

func TestTargetsHandler_EmptyConfig(t *testing.T) {
	engine := policy.NewEngine(&config.Config{})
	handler := api.TargetsHandler(engine)

	req := httptest.NewRequest(http.MethodGet, "/v1/targets", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rr.Code)
	}

	var raw map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &raw); err != nil {
		t.Fatalf("failed to parse JSON response: %v", err)
	}
	if _, exists := raw["targets"]; !exists {
		t.Errorf("expected 'targets' key in response, got %v", raw)
	}
}
