package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/api"
	"rl-probe/internal/audit"
	"rl-probe/internal/config"
	"rl-probe/internal/observability"
	"rl-probe/internal/policy"
)

func buildContractTestConfig(t *testing.T) *config.Config {
	t.Helper()
	return &config.Config{
		Probe: config.ProbeConfig{
			ID: "probe-contract-01",
		},
		Server: config.ServerConfig{
			ListenAddress: "127.0.0.1",
			Port:          9187,
		},
		Security: config.SecurityConfig{
			AllowedSources: []string{"127.0.0.1/32"},
			Authentication: config.AuthenticationConfig{
				Mode:                "hmac-sha256",
				KeyID:               "rl-catalog-key-1",
				SecretFile:          "/run/secrets/rl_hmac_secret",
				MaxClockSkewSeconds: 120,
				Keys: []config.KeyConfig{
					{
						ID:         "rl-catalog-key-1",
						Algorithm:  "hmac-sha256",
						SecretFile: "/run/secrets/rl_hmac_secret",
						SecretEnv:  "RL_HMAC_SECRET_ENV",
					},
				},
			},
		},
		Audit: config.AuditConfig{
			Mode:        "metadata",
			FailureMode: "fail_open",
			LogDir:      t.TempDir(),
			ArchiveDir:  t.TempDir(),
		},
		Targets: []config.TargetConfig{
			{
				ID:          "pg-finance",
				Connector:   "postgresql",
				Host:        "postgres://dbuser:TopSecretPass!@pg-internal.local:5432/fin",
				Port:        5432,
				Database:    "finance",
				User:        "rl_ro_user",
				Password:    "TopSecretPass!98765",
				PasswordEnv: "FINANCE_DB_PASSWORD",
				Scope: config.ScopeConfig{
					Mode:    "restricted",
					Schemas: config.ResourceFilter{Allow: []string{"public"}},
				},
				Capabilities: config.CapabilitiesConfig{
					Metadata:   true,
					Structures: true,
					Fields:     true,
					Statistics: true,
					Users:      false,
				},
			},
			{
				ID:          "ora-hr",
				Connector:   "oracle",
				Host:        "ora-internal.local",
				Port:        1521,
				ServiceName: "HRPDB",
				User:        "ora_ro_user",
				Password:    "OracleSecretPass!4321",
				Scope:       config.ScopeConfig{Mode: "unrestricted"},
				Capabilities: config.CapabilitiesConfig{
					Metadata: true,
					Users:    true,
				},
			},
		},
	}
}

func TestContract_TargetsEndpoint_NoSecretsOrConnectionStrings(t *testing.T) {
	cfg := buildContractTestConfig(t)
	engine := policy.NewEngine(cfg)
	handler := api.TargetsHandler(engine)

	req := httptest.NewRequest(http.MethodGet, "/v1/targets", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rr.Code)
	}

	raw := rr.Body.String()
	forbiddenSubstrings := []string{
		"TopSecretPass!98765",
		"OracleSecretPass!4321",
		"FINANCE_DB_PASSWORD",
		"postgres://",
		"pg-internal.local",
		"ora-internal.local",
		"rl_ro_user",
		"ora_ro_user",
		"rl_hmac_secret",
		"RL_HMAC_SECRET_ENV",
		`"password"`,
		`"connection_string"`,
		`"secret"`,
		`"private_key"`,
	}
	for _, needle := range forbiddenSubstrings {
		if strings.Contains(raw, needle) {
			t.Errorf("contract violation: GET /v1/targets leaked %q in payload: %s", needle, raw)
		}
	}

	var decoded map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}

	targetsRaw, ok := decoded["targets"].([]any)
	if !ok || len(targetsRaw) != 2 {
		t.Fatalf("expected targets array of length 2, got %#v", decoded["targets"])
	}

	for i, item := range targetsRaw {
		obj, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("target[%d] is not a JSON object", i)
		}
		for _, requiredKey := range []string{"id", "connector", "capabilities", "scope"} {
			if _, exists := obj[requiredKey]; !exists {
				t.Errorf("target[%d] missing required contract key %q", i, requiredKey)
			}
		}
	}
}

func TestContract_QueryResponse_PartialAndDeniedCapabilities(t *testing.T) {
	cfg := buildContractTestConfig(t)
	engine := policy.NewEngine(cfg)
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	reg := api.NewSimpleRegistry()
	reg.Register("pg-finance", &stubConnector{})

	handler := api.QueryHandler(engine, auditLogger, reg)
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/query",
		bytes.NewBufferString(`{"target":"pg-finance","resources":["metadata","structures","fields","statistics","users","grants"]}`),
	)
	req = req.WithContext(context.WithValue(req.Context(), "request_id", "req-contract-query-1"))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rr.Code, rr.Body.String())
	}

	var resp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}

	if resp["target"] != "pg-finance" {
		t.Errorf("expected target=pg-finance, got %v", resp["target"])
	}
	if resp["partial"] != true {
		t.Errorf("expected partial=true, got %v", resp["partial"])
	}

	returned, ok := resp["returned_capabilities"].([]any)
	if !ok || len(returned) != 4 {
		t.Fatalf("expected 4 returned_capabilities, got %#v", resp["returned_capabilities"])
	}

	denied, ok := resp["denied_capabilities"].([]any)
	if !ok || len(denied) != 2 {
		t.Fatalf("expected 2 denied_capabilities, got %#v", resp["denied_capabilities"])
	}

	for i, d := range denied {
		dObj, ok := d.(map[string]any)
		if !ok {
			t.Fatalf("denied_capabilities[%d] is not an object", i)
		}
		if dObj["capability"] == "" || dObj["reason"] != "disabled_by_local_policy" {
			t.Errorf("unexpected denied capability entry [%d]: %#v", i, dObj)
		}
	}

	results, ok := resp["results"].(map[string]any)
	if !ok {
		t.Fatalf("expected results object, got %#v", resp["results"])
	}
	if _, hasMeta := results["metadata"]; !hasMeta {
		t.Error("expected results.metadata")
	}
	if _, hasCatalog := results["catalog"]; !hasCatalog {
		t.Error("expected results.catalog")
	}
}

func TestContract_UsersResponse_AllowedAndDenied(t *testing.T) {
	cfg := buildContractTestConfig(t)
	engine := policy.NewEngine(cfg)
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	reg := api.NewSimpleRegistry()
	reg.Register("pg-finance", &stubConnector{})
	reg.Register("ora-hr", &stubConnector{})

	handler := api.UsersHandler(engine, auditLogger, reg)

	t.Run("Allowed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"ora-hr"}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", rr.Code)
		}

		var resp map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if resp["target"] != "ora-hr" || resp["partial"] != false {
			t.Errorf("unexpected target/partial: %v", resp)
		}
		if _, hasDenied := resp["denied_capabilities"]; hasDenied {
			t.Errorf("expected denied_capabilities to be omitted when nothing is denied, got %v", resp["denied_capabilities"])
		}
		users, ok := resp["users"].([]any)
		if !ok || len(users) != 1 {
			t.Fatalf("expected 1 user entry, got %#v", resp["users"])
		}
		u := users[0].(map[string]any)
		for _, field := range []string{"username", "is_expired", "is_locked", "has_password", "inherits", "connection_limit", "permissions"} {
			if _, exists := u[field]; !exists {
				t.Errorf("user object missing required contract key %q", field)
			}
		}
	})

	t.Run("Denied", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{"target":"pg-finance"}`))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", rr.Code)
		}

		var resp map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if resp["partial"] != true {
			t.Errorf("expected partial=true, got %v", resp["partial"])
		}
		if resp["users"] != nil {
			t.Errorf("expected users=null when denied, got %v", resp["users"])
		}
		denied, ok := resp["denied_capabilities"].([]any)
		if !ok || len(denied) != 1 {
			t.Fatalf("expected 1 denied capability, got %#v", resp["denied_capabilities"])
		}
	})
}

// TestContract_CanonicalResponseEnvelope checks PLANNING.md §16 protocol envelope fields:
// api_version, probe_version, request_id, probe_id across all HTTP API handlers.
func TestContract_CanonicalResponseEnvelope(t *testing.T) {
	cfg := buildContractTestConfig(t)
	engine := policy.NewEngine(cfg)
	auditLogger := audit.NewLogger(&bytes.Buffer{}, nil, "", "none", "fail_open")
	defer auditLogger.Close()

	reg := api.NewSimpleRegistry()
	reg.Register("pg-finance", &stubConnector{})
	reg.Register("ora-hr", &stubConnector{})

	storage := observability.NewStorage(t.TempDir())
	poller := observability.NewPoller(storage)
	defer poller.Stop()

	canonicalFields := []string{"api_version", "probe_version", "request_id", "probe_id"}

	endpoints := []struct {
		name    string
		handler http.Handler
		method  string
		path    string
		body    string
	}{
		{"GET /v1/health/live", api.LiveHandler(), http.MethodGet, "/v1/health/live", ""},
		{"GET /v1/health/ready", api.ReadyHandler(), http.MethodGet, "/v1/health/ready", ""},
		{"GET /v1/targets", api.TargetsHandler(engine), http.MethodGet, "/v1/targets", ""},
		{"GET /v1/settings", api.SettingsHandler(cfg), http.MethodGet, "/v1/settings", ""},
		{"POST /v1/query", api.QueryHandler(engine, auditLogger, reg), http.MethodPost, "/v1/query", `{"target":"pg-finance","resources":["metadata"]}`},
		{"POST /v1/users", api.UsersHandler(engine, auditLogger, reg), http.MethodPost, "/v1/users", `{"target":"ora-hr"}`},
		{"GET /v1/logs", api.AuditLogsHandler(cfg), http.MethodGet, "/v1/logs?date=20260725", ""},
		{"GET /v1/targets/{id}/metrics", api.MetricsHandler(storage, poller, cfg), http.MethodGet, "/v1/targets/pg-finance/metrics?date=20260725", ""},
	}

	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			req := httptest.NewRequest(ep.method, ep.path, bytes.NewBufferString(ep.body))
			req = req.WithContext(context.WithValue(req.Context(), "request_id", "req-envelope-check"))
			rr := httptest.NewRecorder()
			ep.handler.ServeHTTP(rr, req)

			if rr.Code != http.StatusOK {
				t.Fatalf("expected 200 OK from %s, got %d", ep.name, rr.Code)
			}

			var payload map[string]any
			if err := json.Unmarshal(rr.Body.Bytes(), &payload); err != nil {
				t.Fatalf("response from %s is not valid JSON object: %v", ep.name, err)
			}

			var missing []string
			for _, field := range canonicalFields {
				val, exists := payload[field]
				if !exists {
					missing = append(missing, field)
					continue
				}
				if strVal, ok := val.(string); !ok || strings.TrimSpace(strVal) == "" {
					t.Errorf("%s returned invalid canonical envelope field %q = %#v (expected non-empty string)", ep.name, field, val)
				}
			}

			if len(missing) > 0 {
				t.Errorf("CONTRACT VIOLATION (PLANNING.md §16): %s missing canonical envelope fields %v", ep.name, missing)
			}
		})
	}
}
