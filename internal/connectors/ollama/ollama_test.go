package ollama

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/domain"
)

const sampleOllamaTagsJSON = `{
  "models": [
    {
      "name": "llama3.1:8b",
      "model": "llama3.1:8b",
      "size": 4661224676,
      "digest": "sha256:abc123",
      "details": {
        "format": "gguf",
        "family": "llama",
        "parameter_size": "8.0B",
        "quantization_level": "Q4_0"
      }
    },
    {
      "name": "nomic-embed-text:latest",
      "model": "nomic-embed-text:latest",
      "size": 274302450,
      "digest": "sha256:def456",
      "details": {
        "format": "gguf",
        "family": "nomic-bert",
        "parameter_size": "137M",
        "quantization_level": "F16"
      }
    }
  ]
}`

const sampleOpenAIModelsJSON = `{
  "object": "list",
  "data": [
    {
      "id": "gpt-4o-mini",
      "object": "model",
      "created": 1715367049,
      "owned_by": "openai"
    },
    {
      "id": "qwen2.5-72b-instruct",
      "object": "model",
      "created": 1720000000,
      "owned_by": "vllm"
    }
  ]
}`

func TestOllama_Discovery_ReadOnlyAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("expected GET, got %s", r.Method)
		}
		if r.URL.Path != "/api/tags" {
			t.Fatalf("expected /api/tags, got %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(sampleOllamaTagsJSON))
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "local-ollama",
		Mode:     ModeOllama,
		BaseURL:  srv.URL,
	})
	defer conn.Close()

	ctx := context.Background()
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "ollama" {
		t.Errorf("expected meta.Name=ollama, got %s", meta.Name)
	}

	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structs))
	}
	if structs[0].Type != "model_version" || structs[0].Schema != "llama" || structs[0].Name != "llama3.1:8b" {
		t.Errorf("unexpected first structure: %+v", structs[0])
	}

	// Scope filtering by schema (family)
	filtered, err := conn.DiscoverStructures(ctx, map[string]any{
		"schemas": []string{"nomic-bert"},
	})
	if err != nil {
		t.Fatalf("DiscoverStructures filtered failed: %v", err)
	}
	if len(filtered) != 1 || filtered[0].Name != "nomic-embed-text:latest" {
		t.Fatalf("expected only nomic-embed-text:latest, got %+v", filtered)
	}

	fields, err := conn.DiscoverFields(ctx, map[string]any{
		"tables": []string{"llama3.1:8b"},
	})
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 5 {
		t.Fatalf("expected 5 metadata fields for llama3.1:8b, got %d", len(fields))
	}
	fieldMap := map[string]string{}
	for _, f := range fields {
		if f.DefaultValue != nil {
			fieldMap[f.Name] = *f.DefaultValue
		}
	}
	if fieldMap["family"] != "llama" || fieldMap["parameter_size"] != "8.0B" || fieldMap["quantization_level"] != "Q4_0" {
		t.Errorf("unexpected field values: %+v", fieldMap)
	}

	stats, err := conn.DiscoverStatistics(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStatistics failed: %v", err)
	}
	if len(stats) != 2 || stats[0].Size != 4661224676 {
		t.Errorf("unexpected stats: %+v", stats)
	}
}

func TestOpenAICompat_Discovery_AndAuthHygiene(t *testing.T) {
	secret := "sk-secret-token-12345"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("expected GET, got %s", r.Method)
		}
		if r.URL.Path != "/v1/models" {
			t.Fatalf("expected /v1/models, got %s", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+secret {
			t.Fatalf("expected Bearer token header, got %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(sampleOpenAIModelsJSON))
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "vllm-gateway",
		Mode:     ModeOpenAICompat,
		BaseURL:  srv.URL,
		Database: "vllm_prod",
		Token:    secret,
	})
	defer conn.Close()

	ctx := context.Background()
	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structs))
	}
	if structs[0].Database != "vllm_prod" || structs[0].Type != "model_version" {
		t.Errorf("unexpected structure: %+v", structs[0])
	}

	fields, err := conn.DiscoverFields(ctx, map[string]any{
		"schemas": []string{"vllm"},
	})
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 3 {
		t.Fatalf("expected 3 fields for vllm model, got %d", len(fields))
	}

	// Verify canceled context never leaks token
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	err = conn.Ping(canceledCtx)
	if err == nil {
		t.Fatal("expected error on canceled context")
	}
	probeErr, ok := err.(*domain.ProbeError)
	if !ok {
		t.Fatalf("expected *domain.ProbeError, got %T", err)
	}
	if strings.Contains(probeErr.Error(), secret) {
		t.Fatal("error leaked secret token")
	}
}
