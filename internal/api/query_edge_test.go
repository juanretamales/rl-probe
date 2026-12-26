package api_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/api"
	"rl-probe/internal/audit"
	"rl-probe/internal/config"
	"rl-probe/internal/domain"
	"rl-probe/internal/policy"
)

func TestQueryHandler_ErrorAndSecurityPaths(t *testing.T) {
	baseCfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID: "t1",
				Capabilities: config.CapabilitiesConfig{
					Metadata:   true,
					Structures: true,
					Fields:     true,
					Statistics: true,
				},
				Scope: config.ScopeConfig{
					Mode:    "restricted",
					Schemas: config.ResourceFilter{Allow: []string{"public"}},
				},
			},
			{
				ID:           "t-none",
				Capabilities: config.CapabilitiesConfig{}, // all false
				Scope:        config.ScopeConfig{Mode: "unrestricted"},
			},
		},
	}

	engine := policy.NewEngine(baseCfg)
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	t.Run("MethodNotAllowed", func(t *testing.T) {
		handler := api.QueryHandler(engine, auditLogger, api.NewSimpleRegistry())
		req := httptest.NewRequest(http.MethodGet, "/v1/query", nil)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405, got %d", rr.Code)
		}
		var errResp map[string]any
		_ = json.Unmarshal(rr.Body.Bytes(), &errResp)
		if errResp["code"] != string(domain.ErrInternalError) {
			t.Errorf("expected code %q, got %v", domain.ErrInternalError, errResp["code"])
		}
		if _, leaked := errResp["Err"]; leaked {
			t.Errorf("internal Err field must not be serialized in JSON: %v", errResp)
		}
	})

	t.Run("InvalidJSON", func(t *testing.T) {
		handler := api.QueryHandler(engine, auditLogger, api.NewSimpleRegistry())
		req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString("{invalid"))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d", rr.Code)
		}
		var errResp map[string]any
		_ = json.Unmarshal(rr.Body.Bytes(), &errResp)
		if errResp["code"] != string(domain.ErrInternalError) {
			t.Errorf("expected code %q, got %v", domain.ErrInternalError, errResp["code"])
		}
		if _, leaked := errResp["Err"]; leaked {
			t.Errorf("internal Err field must not be serialized in JSON: %v", errResp)
		}
	})

	t.Run("TargetNotFound", func(t *testing.T) {
		handler := api.QueryHandler(engine, auditLogger, api.NewSimpleRegistry())
		req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString(`{"target":"does-not-exist","resources":["metadata"]}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusNotFound {
			t.Fatalf("expected 404, got %d", rr.Code)
		}
		var errResp map[string]any
		_ = json.Unmarshal(rr.Body.Bytes(), &errResp)
		if errResp["code"] != string(domain.ErrTargetNotFound) {
			t.Errorf("expected code %q, got %v", domain.ErrTargetNotFound, errResp["code"])
		}
	})

	t.Run("ConnectorNotRegistered", func(t *testing.T) {
		handler := api.QueryHandler(engine, auditLogger, api.NewSimpleRegistry())
		req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString(`{"target":"t1","resources":["metadata"]}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rr.Code)
		}
		var errResp map[string]any
		_ = json.Unmarshal(rr.Body.Bytes(), &errResp)
		if errResp["code"] != string(domain.ErrConnectivityError) {
			t.Errorf("expected code %q, got %v", domain.ErrConnectivityError, errResp["code"])
		}
	})

	t.Run("AllCapabilitiesDeniedAndArbitrarySQLRejectedAsCapability", func(t *testing.T) {
		stub := &stubConnector{}
		reg := api.NewSimpleRegistry()
		reg.Register("t-none", stub)

		handler := api.QueryHandler(engine, auditLogger, reg)
		body := `{"target":"t-none","resources":["metadata","SELECT * FROM pg_shadow; DROP TABLE users;"]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString(body))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200 OK with partial/denied response, got %d", rr.Code)
		}
		if stub.metaCalled || stub.structCalled || stub.fieldsCalled || stub.statsCalled {
			t.Error("no connector discovery methods should be called when all capabilities are denied")
		}

		var resp api.QueryResponse
		if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
			t.Fatalf("failed to decode QueryResponse: %v", err)
		}
		if !resp.Partial {
			t.Error("expected partial=true")
		}
		if len(resp.ReturnedCapabilities) != 0 {
			t.Errorf("expected 0 returned capabilities, got %v", resp.ReturnedCapabilities)
		}
		if len(resp.DeniedCapabilities) != 2 {
			t.Fatalf("expected 2 denied capabilities, got %+v", resp.DeniedCapabilities)
		}
		if resp.DeniedCapabilities[1].Reason != "disabled_by_local_policy" {
			t.Errorf("expected arbitrary SQL resource to be denied by local policy, got %+v", resp.DeniedCapabilities[1])
		}
	})

	t.Run("RestrictedScopePassedToConnector", func(t *testing.T) {
		stub := &stubConnector{}
		reg := api.NewSimpleRegistry()
		reg.Register("t1", stub)

		handler := api.QueryHandler(engine, auditLogger, reg)
		body := `{"target":"t1","resources":["structures"],"scope":{"schemas":["public","private_hr"]}}`
		req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString(body))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rr.Code)
		}
		schemas, ok := stub.capturedScope["schemas"].([]string)
		if !ok || len(schemas) != 1 || schemas[0] != "public" {
			t.Errorf("expected intersected scope schemas=[public], got %#v", stub.capturedScope)
		}
	})

	t.Run("ConnectorErrorsPropagated", func(t *testing.T) {
		cases := []struct {
			name     string
			resource string
			stub     *stubConnector
		}{
			{"metadata", "metadata", &stubConnector{metaErr: domain.NewError(domain.ErrQueryError, "meta fail", nil)}},
			{"structures", "structures", &stubConnector{structErr: domain.NewError(domain.ErrQueryError, "struct fail", nil)}},
			{"fields", "fields", &stubConnector{fieldsErr: domain.NewError(domain.ErrQueryError, "fields fail", nil)}},
			{"statistics", "statistics", &stubConnector{statsErr: domain.NewError(domain.ErrQueryError, "stats fail", nil)}},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				reg := api.NewSimpleRegistry()
				reg.Register("t1", tc.stub)
				handler := api.QueryHandler(engine, auditLogger, reg)

				req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString(`{"target":"t1","resources":["`+tc.resource+`"]}`))
				rr := httptest.NewRecorder()
				handler.ServeHTTP(rr, req)

				if rr.Code != http.StatusInternalServerError {
					t.Fatalf("expected 500 for %s error, got %d", tc.name, rr.Code)
				}
				var errResp map[string]any
				_ = json.Unmarshal(rr.Body.Bytes(), &errResp)
				if errResp["code"] != string(domain.ErrQueryError) {
					t.Errorf("expected code %q, got %v", domain.ErrQueryError, errResp["code"])
				}
			})
		}
	})

	t.Run("RejectsUnknownFields", func(t *testing.T) {
		reg := api.NewSimpleRegistry()
		reg.Register("t1", &stubConnector{})
		handler := api.QueryHandler(engine, auditLogger, reg)

		req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString(`{"target":"t1","resources":["metadata"],"sql":"SELECT 1"}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request for unknown field, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("FailClosedOnAuditWriteError", func(t *testing.T) {
		fcLogger := audit.NewLogger(failingAuditWriter{}, nil, "", "metadata", "fail_closed")
		defer fcLogger.Close()

		reg := api.NewSimpleRegistry()
		reg.Register("t1", &stubConnector{})
		handler := api.QueryHandler(engine, fcLogger, reg)

		req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString(`{"target":"t1","resources":["metadata"]}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 when fail_closed audit write fails, got %d: %s", rr.Code, rr.Body.String())
		}
		var errResp map[string]any
		_ = json.Unmarshal(rr.Body.Bytes(), &errResp)
		if errResp["code"] != string(domain.ErrAuditWriteError) {
			t.Errorf("expected code %q, got %v", domain.ErrAuditWriteError, errResp["code"])
		}
	})
}
