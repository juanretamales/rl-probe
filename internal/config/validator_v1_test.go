package config

import (
	"strings"
	"testing"
)

func TestConfigVersioningAndLimitsValidation(t *testing.T) {
	baseYAML := `
probe:
  id: test-probe
  min_rl_version: "1.0.0"
server:
  listen_address: 127.0.0.1
  port: 8080
security:
  allowed_sources: ["127.0.0.1/32"]
  authentication:
    mode: hmac-sha256
    key_id: k1
    secret_file: secret.key
audit:
  mode: metadata
  failure_mode: fail_open
  capability_failure_modes:
    users: fail_closed
  retention_days: 30
limits:
  default_page_size: 50
  max_page_size: 200
  max_concurrent_queries: 10
targets: []
`
	cfg, err := Parse(strings.NewReader("config_version: \"1\"\n" + baseYAML))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}

	badVer, _ := Parse(strings.NewReader("config_version: \"99\"\n" + baseYAML))
	if err := badVer.Validate(); err == nil {
		t.Fatalf("expected error for unsupported config_version")
	}

	badModeYAML := strings.ReplaceAll(baseYAML, "users: fail_closed", "users: invalid_mode")
	badMode, _ := Parse(strings.NewReader(badModeYAML))
	if err := badMode.Validate(); err == nil {
		t.Fatalf("expected error for invalid capability_failure_modes")
	}

	badLimitsYAML := strings.ReplaceAll(baseYAML, "default_page_size: 50", "default_page_size: 500")
	badLimits, _ := Parse(strings.NewReader(badLimitsYAML))
	if err := badLimits.Validate(); err == nil {
		t.Fatalf("expected error when default_page_size > max_page_size")
	}
}
