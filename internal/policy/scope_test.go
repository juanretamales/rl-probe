package policy_test

import (
	"testing"

	"rl-probe/internal/config"
	"rl-probe/internal/domain"
	"rl-probe/internal/policy"
)

func TestEvaluateScope_Restricted(t *testing.T) {
	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID: "t1",
				Scope: config.ScopeConfig{
					Mode: "restricted",
					Schemas: config.ResourceFilter{
						Allow: []string{"public", "reports"},
					},
				},
			},
		},
	}

	engine := policy.NewEngine(cfg)

	req := domain.QueryRequest{
		Target: "t1",
		Scope: map[string]any{
			"schemas": []any{"public", "private", "reports"},
		},
	}

	effectiveScope, err := engine.EvaluateScope(req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	schemas, ok := effectiveScope["schemas"].([]string)
	if !ok {
		t.Fatalf("expected schemas in scope to be []string")
	}

	if len(schemas) != 2 {
		t.Fatalf("expected 2 schemas, got %d", len(schemas))
	}

	if schemas[0] != "public" && schemas[1] != "reports" {
		t.Errorf("expected public and reports, got %v", schemas)
	}
}

func TestEvaluateScope_Unrestricted(t *testing.T) {
	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID: "t1",
				Scope: config.ScopeConfig{
					Mode: "unrestricted",
				},
			},
		},
	}

	engine := policy.NewEngine(cfg)

	req := domain.QueryRequest{
		Target: "t1",
		Scope: map[string]any{
			"schemas": []any{"public", "private"},
		},
	}

	effectiveScope, err := engine.EvaluateScope(req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	schemas, ok := effectiveScope["schemas"].([]any)
	if !ok {
		t.Fatalf("expected schemas to remain []any for unrestricted")
	}

	if len(schemas) != 2 {
		t.Fatalf("expected 2 schemas in unrestricted mode")
	}
}
