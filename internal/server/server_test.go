package server_test

import (
	"testing"

	"rl-probe/internal/config"
	"rl-probe/internal/server"
)

func TestNewServer_OmitUnsupportedTargets(t *testing.T) {
	cfg := &config.Config{
		Probe: config.ProbeConfig{ID: "test-probe"},
		Security: config.SecurityConfig{
			AllowedSources: []string{"127.0.0.1/32"},
			Authentication: config.AuthenticationConfig{
				KeyID:               "test-key",
				SecretFile:          "/tmp/secret",
				MaxClockSkewSeconds: 120,
			},
		},
		Audit: config.AuditConfig{
			Mode: "metadata",
			LogDir: t.TempDir(),
			ShadowDir: t.TempDir(),
		},
		Targets: []config.TargetConfig{
			{
				ID:        "target-postgres-valid",
				Connector: "postgresql",
				Host:      "localhost",
				Port:      5432,
				Database:  "testdb",
				User:      "testuser",
				Password:  "testpass",
			},
			{
				ID:        "target-cognos-unsupported",
				Connector: "cognos",
				Host:      "localhost",
				Port:      443,
			},
			{
				ID:        "target-synapse-unsupported",
				Connector: "synapse",
				Host:      "localhost",
				Port:      8000,
			},
			{
				ID:        "target-qlik-unsupported",
				Connector: "qlik",
				Host:      "localhost",
				Port:      443,
			},
			{
				ID:        "target-mode-unsupported",
				Connector: "mode",
				Host:      "localhost",
				Port:      443,
			},
		},
	}

	// NewServer should NOT panic even with unsupported connectors
	srv := server.NewServer(cfg)
	if srv == nil {
		t.Fatal("expected srv to not be nil")
	}
	defer srv.Close()

	// Verify that unsupported targets were omitted
	omitted := srv.OmittedTargets()
	if len(omitted) != 4 {
		t.Fatalf("expected 4 omitted targets, got %d", len(omitted))
	}

	expectedOmitted := []string{
		"target-cognos-unsupported",
		"target-synapse-unsupported",
		"target-qlik-unsupported",
		"target-mode-unsupported",
	}

	for i, expectedID := range expectedOmitted {
		if omitted[i].ID != expectedID {
			t.Errorf("expected omitted[%d] to be %s, got %s", i, expectedID, omitted[i].ID)
		}
	}

	// Verify that active targets only include postgresql
	if len(cfg.Targets) != 1 {
		t.Fatalf("expected 1 active target in config, got %d", len(cfg.Targets))
	}
	if cfg.Targets[0].ID != "target-postgres-valid" {
		t.Errorf("expected active target to be target-postgres-valid, got %s", cfg.Targets[0].ID)
	}
}

func TestConnectorFactory_BetaGate(t *testing.T) {
	target := config.TargetConfig{
		ID:        "sf-beta",
		Connector: "snowflake",
		Host:      "acct.snowflakecomputing.com",
	}

	// Disabled by default
	f := server.NewConnectorFactory()
	if _, err := f.Create(target); err == nil {
		t.Fatal("expected beta connector snowflake to be disabled by default")
	}

	// Enabled via config option
	fEnabled := server.NewConnectorFactoryWithOptions(true)
	if conn, err := fEnabled.Create(target); err != nil || conn == nil {
		t.Fatalf("expected beta connector to load when enableBeta=true, got err=%v", err)
	}

	// Enabled via per-connector environment variable
	t.Setenv("RL_ENABLE_CONNECTOR_SNOWFLAKE", "true")
	if conn, err := f.Create(target); err != nil || conn == nil {
		t.Fatalf("expected beta connector to load via RL_ENABLE_CONNECTOR_SNOWFLAKE, got err=%v", err)
	}
}
