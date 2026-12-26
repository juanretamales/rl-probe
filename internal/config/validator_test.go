package config_test

import (
	"strings"
	"testing"

	"rl-probe/internal/config"
	"rl-probe/internal/domain"
)

func TestValidateConfig_MissingTargetID(t *testing.T) {
	yamlData := `
probe:
  id: probe-01
security:
  authentication:
    mode: hmac-sha256
    key_id: test
    secret_file: /tmp/test
targets:
  - connector: postgresql
`
	cfg, _ := config.Parse(strings.NewReader(yamlData))
	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for missing target id, got nil")
	}
	
	probeErr, ok := err.(*domain.ProbeError)
	if !ok || probeErr.Code != domain.ErrConfigurationError {
		t.Fatalf("expected CONFIGURATION_ERROR, got %v", err)
	}
}

func TestValidateConfig_MissingConnector(t *testing.T) {
	yamlData := `
probe:
  id: probe-01
security:
  authentication:
    mode: hmac-sha256
    key_id: test
    secret_file: /tmp/test
targets:
  - id: t1
`
	cfg, _ := config.Parse(strings.NewReader(yamlData))
	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for missing connector, got nil")
	}
}

func TestValidateConfig_NoSecretInYaml(t *testing.T) {
	yamlData := `
probe:
  id: probe-01
security:
  authentication:
    secret: "my-secret-key" # This shouldn't be allowed as per rules
`
	// Since we defined AuthenticationConfig without "secret" field, Decode will fail
	// with strict parsing (KnownFields(true)) because "secret" is unknown.
	_, err := config.Parse(strings.NewReader(yamlData))
	if err == nil {
		t.Fatal("expected error due to strict parsing of unknown field 'secret'")
	}
}

func TestValidateConfig_Valid(t *testing.T) {
	yamlData := `
probe:
  id: probe-01
security:
  authentication:
    keys:
      - id: key1
        algorithm: ed25519
        public_key_env: PUBLIC_KEY
targets:
  - id: t1
    connector: postgresql
`
	cfg, _ := config.Parse(strings.NewReader(yamlData))
	err := cfg.Validate()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestValidateConfig_AIConnectors(t *testing.T) {
	yamlData := `
probe:
  id: probe-ai-01
security:
  authentication:
    mode: hmac-sha256
    key_id: k1
    secret_file: /tmp/secret
targets:
  - id: ollama-local
    connector: ollama
  - id: vllm-gw
    connector: openai_compat
  - id: mlflow-reg
    connector: mlflow
  - id: crm-mcp
    connector: mcp
`
	cfg, err := config.Parse(strings.NewReader(yamlData))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected AI connectors to validate, got %v", err)
	}
}

func TestValidateConfig_UnsupportedConnector(t *testing.T) {
	yamlData := `
probe:
  id: probe-01
security:
  authentication:
    mode: hmac-sha256
    key_id: k1
    secret_file: /tmp/secret
targets:
  - id: bad-target
    connector: unknown_engine
`
	cfg, err := config.Parse(strings.NewReader(yamlData))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	err = cfg.Validate()
	if err == nil {
		t.Fatal("expected error for unsupported connector, got nil")
	}
	probeErr, ok := err.(*domain.ProbeError)
	if !ok || probeErr.Code != domain.ErrConfigurationError {
		t.Fatalf("expected CONFIGURATION_ERROR, got %v", err)
	}
}

func TestValidateConfig_AuditExport(t *testing.T) {
	validS3 := `
probe:
  id: probe-01
security:
  authentication:
    mode: hmac-sha256
    key_id: k1
    secret_file: /tmp/secret
audit:
  mode: metadata
  export:
    enabled: true
    destination: s3
    bucket: my-audit-bucket
    prefix: prod
    region: us-east-1
    access_key_env: S3_ACCESS_KEY
    secret_key_env: S3_SECRET_KEY
    timeout_seconds: 15
`
	cfg, err := config.Parse(strings.NewReader(validS3))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid s3 export config, got %v", err)
	}

	invalidDest := `
probe:
  id: probe-01
security:
  authentication:
    mode: hmac-sha256
    key_id: k1
    secret_file: /tmp/secret
audit:
  export:
    enabled: true
    destination: ftp
`
	cfg2, err := config.Parse(strings.NewReader(invalidDest))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if err := cfg2.Validate(); err == nil {
		t.Fatal("expected error for unsupported audit export destination")
	}
}
