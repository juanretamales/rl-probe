package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/api"
	"rl-probe/internal/config"
)

func TestSettingsHandler_HappyPathAndRedactsSecrets(t *testing.T) {
	cfg := &config.Config{
		Probe: config.ProbeConfig{
			ID: "probe-finanzas-01",
		},
		Server: config.ServerConfig{
			ListenAddress: "127.0.0.1",
			Port:          9187,
		},
		Security: config.SecurityConfig{
			AllowedSources: []string{"10.20.30.15/32"},
			Authentication: config.AuthenticationConfig{
				Mode:                "hmac-sha256",
				KeyID:               "secret-key-id-01",
				SecretFile:          "/run/secrets/hmac_top_secret.key",
				MaxClockSkewSeconds: 120,
				Keys: []config.KeyConfig{
					{
						ID:            "key-hmac-1",
						Algorithm:     "hmac-sha256",
						SecretFile:    "/run/secrets/key1.secret",
						SecretEnv:     "RL_SECRET_ENV_1",
						PublicKeyFile: "/run/secrets/key1.pub",
					},
				},
			},
		},
		Audit: config.AuditConfig{
			Mode:        "metadata",
			FailureMode: "fail_closed",
			ArchiveDir:  "/var/lib/rl-probe/archive",
		},
		Targets: []config.TargetConfig{
			{
				ID:          "pg-main",
				Connector:   "postgresql",
				Host:        "pg01.internal",
				Port:        5432,
				Database:    "prod",
				User:        "rl_ro",
				Password:    "SuperSecretDBPassword999!",
				PasswordEnv: "PG_MAIN_SECRET_ENV",
				Scope: config.ScopeConfig{
					Mode: "restricted",
					Schemas: config.ResourceFilter{
						Allow: []string{"public"},
					},
				},
				Capabilities: config.CapabilitiesConfig{
					Metadata:   true,
					Structures: true,
				},
			},
		},
	}

	handler := api.SettingsHandler(cfg)
	req := httptest.NewRequest(http.MethodGet, "/v1/settings", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected status 200 OK, got %d", rr.Code)
	}

	if ct := rr.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}

	rawBody := rr.Body.String()
	forbidden := []string{
		"SuperSecretDBPassword999!",
		"PG_MAIN_SECRET_ENV",
		"/run/secrets/hmac_top_secret.key",
		"/run/secrets/key1.secret",
		"RL_SECRET_ENV_1",
		"secret-key-id-01",
		"key-hmac-1",
		`"password"`,
		`"secret_file"`,
	}
	for _, secret := range forbidden {
		if strings.Contains(rawBody, secret) {
			t.Errorf("GET /v1/settings leaked sensitive field or value %q in body: %s", secret, rawBody)
		}
	}

	var resp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to parse settings response: %v", err)
	}

	probeMap, ok := resp["probe"].(map[string]any)
	if !ok || probeMap["id"] != "probe-finanzas-01" {
		t.Errorf("unexpected probe section: %v", resp["probe"])
	}

	serverMap, ok := resp["server"].(map[string]any)
	if !ok || serverMap["listen_address"] != "127.0.0.1" || serverMap["port"].(float64) != 9187 {
		t.Errorf("unexpected server section: %v", resp["server"])
	}

	auditMap, ok := resp["audit"].(map[string]any)
	if !ok || auditMap["mode"] != "metadata" || auditMap["failure_mode"] != "fail_closed" {
		t.Errorf("unexpected audit section: %v", resp["audit"])
	}

	targetsSlice, ok := resp["targets"].([]any)
	if !ok || len(targetsSlice) != 1 {
		t.Fatalf("expected 1 target in settings, got %v", resp["targets"])
	}
	firstTarget := targetsSlice[0].(map[string]any)
	if firstTarget["id"] != "pg-main" || firstTarget["connector"] != "postgresql" {
		t.Errorf("unexpected target metadata: %v", firstTarget)
	}
}

func TestSettingsHandler_MethodNotAllowed(t *testing.T) {
	handler := api.SettingsHandler(&config.Config{})

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			req := httptest.NewRequest(method, "/v1/settings", nil)
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)

			if rr.Code != http.StatusMethodNotAllowed {
				t.Errorf("expected 405 Method Not Allowed for %s, got %d", method, rr.Code)
			}
		})
	}
}
