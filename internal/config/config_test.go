package config_test

import (
	"strings"
	"testing"

	"rl-probe/internal/config"
)

func TestParseConfig_Success(t *testing.T) {
	yamlData := `
probe:
  id: probe-test-01

server:
  listen_address: 127.0.0.1
  port: 9187

security:
  allowed_sources:
    - 127.0.0.1/32
  authentication:
    mode: hmac-sha256
    key_id: test-key
    secret_file: /tmp/secret
    max_clock_skew_seconds: 120

targets:
  - id: pg-test
    connector: postgresql
    host: localhost
    port: 5432
    database: testing
    scope:
      mode: restricted
      schemas:
        allow:
          - public
    capabilities:
      metadata: true
      structures: true
      fields: true
`

	reader := strings.NewReader(yamlData)
	cfg, err := config.Parse(reader)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.Probe.ID != "probe-test-01" {
		t.Errorf("expected probe.id 'probe-test-01', got '%s'", cfg.Probe.ID)
	}

	if cfg.Server.Port != 9187 {
		t.Errorf("expected server.port 9187, got %d", cfg.Server.Port)
	}

	if len(cfg.Targets) != 1 {
		t.Fatalf("expected 1 target, got %d", len(cfg.Targets))
	}

	target := cfg.Targets[0]
	if target.ID != "pg-test" {
		t.Errorf("expected target.id 'pg-test', got '%s'", target.ID)
	}
	if target.Scope.Mode != "restricted" {
		t.Errorf("expected scope.mode 'restricted', got '%s'", target.Scope.Mode)
	}
	if !target.Capabilities.Metadata {
		t.Errorf("expected capabilities.metadata to be true")
	}
	if target.Capabilities.Users {
		t.Errorf("expected capabilities.users to be false (default)")
	}
}
