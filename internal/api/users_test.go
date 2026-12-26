package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"rl-probe/internal/api"
	"rl-probe/internal/audit"
	"rl-probe/internal/config"
	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
	"rl-probe/internal/policy"
)

// stubConnector is a configurable in-memory connectors.Connector for isolated API tests.
type stubConnector struct {
	mu             sync.Mutex
	metaErr        error
	structErr      error
	fieldsErr      error
	statsErr       error
	usersErr       error
	usersResult    []connectors.User
	usersCalled    bool
	structCalled   bool
	fieldsCalled   bool
	statsCalled    bool
	metaCalled     bool
	capturedScope  map[string]any
}

func (s *stubConnector) Connect(ctx context.Context) error { return nil }
func (s *stubConnector) Ping(ctx context.Context) error    { return nil }
func (s *stubConnector) Close() error                      { return nil }

func (s *stubConnector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	s.mu.Lock()
	s.metaCalled = true
	s.mu.Unlock()
	if s.metaErr != nil {
		return nil, s.metaErr
	}
	return &connectors.Metadata{Version: "16.2", Name: "stubdb"}, nil
}

func (s *stubConnector) DiscoverStructures(ctx context.Context, scope map[string]any) ([]connectors.Structure, error) {
	s.mu.Lock()
	s.structCalled = true
	s.capturedScope = scope
	s.mu.Unlock()
	if s.structErr != nil {
		return nil, s.structErr
	}
	return []connectors.Structure{
		{Database: "stubdb", Schema: "public", Name: "accounts", Type: "table"},
	}, nil
}

func (s *stubConnector) DiscoverFields(ctx context.Context, scope map[string]any) ([]connectors.Field, error) {
	s.mu.Lock()
	s.fieldsCalled = true
	s.capturedScope = scope
	s.mu.Unlock()
	if s.fieldsErr != nil {
		return nil, s.fieldsErr
	}
	return []connectors.Field{
		{Database: "stubdb", Schema: "public", Table: "accounts", Name: "id", Type: "bigint", IsPK: true},
	}, nil
}

func (s *stubConnector) DiscoverStatistics(ctx context.Context, scope map[string]any) ([]connectors.Statistic, error) {
	s.mu.Lock()
	s.statsCalled = true
	s.capturedScope = scope
	s.mu.Unlock()
	if s.statsErr != nil {
		return nil, s.statsErr
	}
	return []connectors.Statistic{
		{Database: "stubdb", Schema: "public", Table: "accounts", RowCount: 42, Size: 8192},
	}, nil
}

func (s *stubConnector) DiscoverUsers(ctx context.Context, scope map[string]any) ([]connectors.User, error) {
	s.mu.Lock()
	s.usersCalled = true
	s.capturedScope = scope
	s.mu.Unlock()
	if s.usersErr != nil {
		return nil, s.usersErr
	}
	if s.usersResult != nil {
		return s.usersResult, nil
	}
	return []connectors.User{
		{
			Username:        "report_reader",
			IsExpired:       false,
			IsLocked:        false,
			HasPassword:     true,
			Inherits:        true,
			ConnectionLimit: 10,
			Permissions:     []string{"SELECT"},
		},
	}, nil
}

func TestUsersHandler_HappyPath(t *testing.T) {
	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID: "pg-users",
				Capabilities: config.CapabilitiesConfig{
					Users: true,
				},
				Scope: config.ScopeConfig{
					Mode: "unrestricted",
				},
			},
		},
	}

	engine := policy.NewEngine(cfg)
	var auditBuf bytes.Buffer
	auditLogger := audit.NewLogger(&auditBuf, nil, "", "metadata", "fail_open")

	stub := &stubConnector{}
	registry := api.NewSimpleRegistry()
	registry.Register("pg-users", stub)

	handler := api.UsersHandler(engine, auditLogger, registry)

	body := []byte(`{"target":"pg-users","resources":["metadata"]}`) // resources should be overridden to ["users"]
	req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewReader(body))
	req = req.WithContext(context.WithValue(req.Context(), "request_id", "req-users-1"))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	auditLogger.Close()

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rr.Code, rr.Body.String())
	}

	if !stub.usersCalled {
		t.Error("expected DiscoverUsers to be called on connector")
	}

	var resp domain.UsersResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode UsersResponse: %v", err)
	}

	if resp.Target != "pg-users" {
		t.Errorf("expected target pg-users, got %q", resp.Target)
	}
	if resp.Partial {
		t.Errorf("expected partial=false when users capability is allowed")
	}
	if len(resp.ReturnedCapabilities) != 1 || resp.ReturnedCapabilities[0] != "users" {
		t.Errorf("expected returned_capabilities=[\"users\"], got %v", resp.ReturnedCapabilities)
	}
	if len(resp.DeniedCapabilities) != 0 {
		t.Errorf("expected no denied capabilities, got %v", resp.DeniedCapabilities)
	}

	usersSlice, ok := resp.Users.([]any)
	if !ok || len(usersSlice) != 1 {
		t.Fatalf("expected 1 user in response, got %#v", resp.Users)
	}
	firstUser := usersSlice[0].(map[string]any)
	if firstUser["username"] != "report_reader" {
		t.Errorf("expected username report_reader, got %v", firstUser["username"])
	}

	if !strings.Contains(auditBuf.String(), "/v1/users") {
		t.Errorf("expected audit record for /v1/users, got %q", auditBuf.String())
	}
}

func TestUsersHandler_CapabilityDeniedReturnsPartialResponse(t *testing.T) {
	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID: "pg-no-users",
				Capabilities: config.CapabilitiesConfig{
					Metadata: true,
					Users:    false,
				},
				Scope: config.ScopeConfig{Mode: "unrestricted"},
			},
		},
	}

	engine := policy.NewEngine(cfg)
	var auditBuf bytes.Buffer
	auditLogger := audit.NewLogger(&auditBuf, nil, "", "metadata", "fail_open")

	stub := &stubConnector{}
	registry := api.NewSimpleRegistry()
	registry.Register("pg-no-users", stub)

	handler := api.UsersHandler(engine, auditLogger, registry)

	req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"pg-no-users"}`))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	auditLogger.Close()

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK with partial response, got %d", rr.Code)
	}

	if stub.usersCalled {
		t.Error("expected DiscoverUsers NOT to be called when users capability is denied")
	}

	var resp domain.UsersResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode UsersResponse: %v", err)
	}

	if !resp.Partial {
		t.Error("expected partial=true when users capability is denied")
	}
	if len(resp.ReturnedCapabilities) != 0 {
		t.Errorf("expected empty returned_capabilities, got %v", resp.ReturnedCapabilities)
	}
	if len(resp.DeniedCapabilities) != 1 || resp.DeniedCapabilities[0].Capability != "users" || resp.DeniedCapabilities[0].Reason != "disabled_by_local_policy" {
		t.Errorf("unexpected denied_capabilities: %+v", resp.DeniedCapabilities)
	}
	if resp.Users != nil {
		t.Errorf("expected users=nil when denied, got %v", resp.Users)
	}
	if !strings.Contains(auditBuf.String(), "pg-no-users") {
		t.Errorf("expected audit log entry even when capability denied, got %q", auditBuf.String())
	}
}

func TestUsersHandler_MethodNotAllowed(t *testing.T) {
	engine := policy.NewEngine(&config.Config{})
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	handler := api.UsersHandler(engine, auditLogger, api.NewSimpleRegistry())

	req := httptest.NewRequest(http.MethodGet, "/v1/users", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 Method Not Allowed, got %d", rr.Code)
	}

	var errResp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to parse error response: %v", err)
	}
	if errResp["code"] != string(domain.ErrInternalError) {
		t.Errorf("expected error code %q, got %v", domain.ErrInternalError, errResp["code"])
	}
	if _, leaked := errResp["Err"]; leaked {
		t.Errorf("internal Err field must not be serialized in JSON: %v", errResp)
	}
}

func TestUsersHandler_InvalidJSONPayload(t *testing.T) {
	engine := policy.NewEngine(&config.Config{})
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	handler := api.UsersHandler(engine, auditLogger, api.NewSimpleRegistry())

	req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target": bad-json`))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request, got %d", rr.Code)
	}

	var errResp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to parse error response: %v", err)
	}
	if errResp["code"] != string(domain.ErrInternalError) {
		t.Errorf("expected error code %q, got %v", domain.ErrInternalError, errResp["code"])
	}
	if _, leaked := errResp["Err"]; leaked {
		t.Errorf("internal Err field must not be serialized in JSON: %v", errResp)
	}
}

func TestUsersHandler_TargetNotFound(t *testing.T) {
	engine := policy.NewEngine(&config.Config{
		Targets: []config.TargetConfig{{ID: "existing-target"}},
	})
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	handler := api.UsersHandler(engine, auditLogger, api.NewSimpleRegistry())

	req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"missing-target"}`))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 Not Found, got %d", rr.Code)
	}

	var errResp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to parse error response: %v", err)
	}
	if errResp["code"] != string(domain.ErrTargetNotFound) {
		t.Errorf("expected normalized error code %q, got %v", domain.ErrTargetNotFound, errResp["code"])
	}
	if errResp["message"] == "" {
		t.Errorf("expected non-empty error message, got %v", errResp)
	}
}

func TestUsersHandler_ConnectorMissingReturnsConnectivityError(t *testing.T) {
	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID:           "pg-unregistered",
				Capabilities: config.CapabilitiesConfig{Users: true},
				Scope:        config.ScopeConfig{Mode: "unrestricted"},
			},
		},
	}
	engine := policy.NewEngine(cfg)
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	handler := api.UsersHandler(engine, auditLogger, api.NewSimpleRegistry())

	req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"pg-unregistered"}`))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 Internal Server Error, got %d", rr.Code)
	}

	var errResp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to parse error response: %v", err)
	}
	if errResp["code"] != string(domain.ErrConnectivityError) {
		t.Errorf("expected normalized error code %q, got %v", domain.ErrConnectivityError, errResp["code"])
	}
}

func TestUsersHandler_ConnectorErrorNormalizedAndGeneric(t *testing.T) {
	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID:           "pg-err",
				Capabilities: config.CapabilitiesConfig{Users: true},
				Scope:        config.ScopeConfig{Mode: "unrestricted"},
			},
		},
	}
	engine := policy.NewEngine(cfg)
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	t.Run("ProbeError", func(t *testing.T) {
		stub := &stubConnector{usersErr: domain.NewError(domain.ErrQueryError, "failed to discover users", nil)}
		reg := api.NewSimpleRegistry()
		reg.Register("pg-err", stub)

		handler := api.UsersHandler(engine, auditLogger, reg)
		req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"pg-err"}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rr.Code)
		}
		var errResp map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("failed to parse error response: %v", err)
		}
		if errResp["code"] != string(domain.ErrQueryError) {
			t.Errorf("expected code %q, got %v", domain.ErrQueryError, errResp["code"])
		}
	})

	t.Run("GenericError", func(t *testing.T) {
		stub := &stubConnector{usersErr: errors.New("boom")}
		reg := api.NewSimpleRegistry()
		reg.Register("pg-err", stub)

		handler := api.UsersHandler(engine, auditLogger, reg)
		req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"pg-err"}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rr.Code)
		}
		var errResp map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("failed to parse error response: %v", err)
		}
		if errResp["error"] != "boom" {
			t.Errorf("expected error 'boom', got %v", errResp["error"])
		}
	})
}

func TestUsersHandler_RestrictedScopeIntersection(t *testing.T) {
	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID:           "pg-scoped",
				Capabilities: config.CapabilitiesConfig{Users: true},
				Scope: config.ScopeConfig{
					Mode:    "restricted",
					Schemas: config.ResourceFilter{Allow: []string{"public"}},
				},
			},
		},
	}

	engine := policy.NewEngine(cfg)
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	stub := &stubConnector{}
	reg := api.NewSimpleRegistry()
	reg.Register("pg-scoped", stub)

	handler := api.UsersHandler(engine, auditLogger, reg)
	body := `{"target":"pg-scoped","scope":{"schemas":["public","pg_catalog","secret_schema"]}}`
	req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(body))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rr.Code)
	}

	schemas, ok := stub.capturedScope["schemas"].([]string)
	if !ok {
		t.Fatalf("expected schemas []string in effective scope, got %#v", stub.capturedScope)
	}
	if len(schemas) != 1 || schemas[0] != "public" {
		t.Errorf("expected effective scope schemas=[public], got %v", schemas)
	}
}

type failingAuditWriter struct{}

func (failingAuditWriter) Write(p []byte) (int, error) {
	return 0, errors.New("disk full")
}

func TestUsersHandler_FailClosedOnAuditWriteError(t *testing.T) {
	cfg := &config.Config{
		Probe: config.ProbeConfig{ID: "probe-fc"},
		Targets: []config.TargetConfig{
			{
				ID:           "pg-users-allowed",
				Capabilities: config.CapabilitiesConfig{Users: true},
				Scope:        config.ScopeConfig{Mode: "unrestricted"},
			},
			{
				ID:           "pg-users-denied",
				Capabilities: config.CapabilitiesConfig{Users: false},
				Scope:        config.ScopeConfig{Mode: "unrestricted"},
			},
		},
	}

	engine := policy.NewEngine(cfg)
	stub := &stubConnector{}
	reg := api.NewSimpleRegistry()
	reg.Register("pg-users-allowed", stub)
	reg.Register("pg-users-denied", stub)

	t.Run("AllowedBranchFailsClosedWithoutLeakingUsers", func(t *testing.T) {
		auditLogger := audit.NewLogger(failingAuditWriter{}, nil, "", "metadata", "fail_closed")
		defer auditLogger.Close()

		handler := api.UsersHandler(engine, auditLogger, reg)
		req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"pg-users-allowed"}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 when fail_closed audit write fails, got %d: %s", rr.Code, rr.Body.String())
		}
		if strings.Contains(rr.Body.String(), "report_reader") {
			t.Fatalf("response leaked user data despite fail_closed audit failure: %s", rr.Body.String())
		}
		var errResp map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("failed to parse error JSON: %v", err)
		}
		if errResp["code"] != string(domain.ErrAuditWriteError) {
			t.Errorf("expected error code %q, got %v", domain.ErrAuditWriteError, errResp["code"])
		}
	})

	t.Run("DeniedBranchFailsClosedOnAuditError", func(t *testing.T) {
		auditLogger := audit.NewLogger(failingAuditWriter{}, nil, "", "metadata", "fail_closed")
		defer auditLogger.Close()

		handler := api.UsersHandler(engine, auditLogger, reg)
		req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"pg-users-denied"}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 when fail_closed audit write fails on denied branch, got %d: %s", rr.Code, rr.Body.String())
		}
		var errResp map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("failed to parse error JSON: %v", err)
		}
		if errResp["code"] != string(domain.ErrAuditWriteError) {
			t.Errorf("expected error code %q, got %v", domain.ErrAuditWriteError, errResp["code"])
		}
	})
}

func TestUsersHandler_RejectsUnknownFields(t *testing.T) {
	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID:           "pg-users",
				Capabilities: config.CapabilitiesConfig{Users: true},
				Scope:        config.ScopeConfig{Mode: "unrestricted"},
			},
		},
	}
	engine := policy.NewEngine(cfg)
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	reg := api.NewSimpleRegistry()
	reg.Register("pg-users", &stubConnector{})

	handler := api.UsersHandler(engine, auditLogger, reg)
	req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"pg-users","sql":"SELECT * FROM pg_shadow"}`))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for unknown JSON field, got %d: %s", rr.Code, rr.Body.String())
	}
	var errResp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if errResp["code"] != string(domain.ErrInternalError) {
		t.Errorf("expected code %q, got %v", domain.ErrInternalError, errResp["code"])
	}
}
