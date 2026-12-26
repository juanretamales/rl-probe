package openapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

const sampleOpenAPI3JSON = `{
  "openapi": "3.0.3",
  "info": {
    "title": "Petstore Sample API",
    "version": "1.2.0"
  },
  "paths": {
    "/pet/{petId}": {
      "parameters": [
        {
          "name": "petId",
          "in": "path",
          "required": true,
          "description": "ID of pet to return",
          "schema": { "type": "integer", "format": "int64" }
        }
      ],
      "get": {
        "tags": ["pet"],
        "summary": "Find pet by ID",
        "parameters": [
          {
            "name": "X-Trace-Id",
            "in": "header",
            "required": false,
            "schema": { "type": "string" }
          }
        ],
        "responses": {
          "200": {
            "description": "successful operation",
            "content": {
              "application/json": {
                "schema": { "$ref": "#/components/schemas/Pet" }
              }
            }
          }
        }
      }
    },
    "/pet/findByStatus": {
      "get": {
        "tags": ["pet"],
        "summary": "Finds Pets by status",
        "parameters": [
          {
            "name": "status",
            "in": "query",
            "required": true,
            "description": "Status values",
            "schema": { "type": "string" }
          }
        ],
        "responses": {
          "200": {
            "description": "successful operation",
            "content": {
              "application/json": {
                "schema": {
                  "type": "array",
                  "items": { "$ref": "#/components/schemas/Pet" }
                }
              }
            }
          }
        }
      }
    },
    "/store/order": {
      "post": {
        "description": "Place an order for a pet",
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": { "$ref": "#/components/schemas/Order" }
            }
          }
        },
        "responses": {
          "201": {
            "description": "created"
          }
        }
      }
    }
  },
  "components": {
    "schemas": {
      "Pet": {
        "type": "object",
        "required": ["name"],
        "properties": {
          "id": { "type": "integer", "format": "int64" },
          "name": { "type": "string", "description": "Pet name" }
        }
      },
      "Order": {
        "type": "object",
        "required": ["quantity"],
        "properties": {
          "quantity": { "type": "integer", "format": "int32" },
          "complete": { "type": "boolean" }
        }
      }
    }
  }
}`

func TestOpenAPI3_HTTPServer_Discovery(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("X-API-Key")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(sampleOpenAPI3JSON))
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID:   "petstore-test",
		SpecURL:    srv.URL,
		AuthHeader: "X-API-Key",
		Token:      "secret-token-123",
	})

	ctx := context.Background()
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	if gotAuth != "secret-token-123" {
		t.Fatalf("expected auth header secret-token-123, got %q", gotAuth)
	}

	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "Petstore Sample API" || meta.Version != "1.2.0" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}

	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 3 {
		t.Fatalf("expected 3 structures, got %d", len(structs))
	}

	// Sorted paths: /pet/findByStatus, /pet/{petId}, /store/order
	if structs[0].Name != "GET /pet/findByStatus" || structs[0].Schema != "pet" || structs[0].Type != "endpoint" || structs[0].Database != "petstore-test" {
		t.Fatalf("unexpected first structure: %+v", structs[0])
	}
	if structs[2].Name != "POST /store/order" || structs[2].Schema != "default" {
		t.Fatalf("unexpected third structure (default tag): %+v", structs[2])
	}
	if structs[2].Description == nil || *structs[2].Description != "Place an order for a pet" {
		t.Fatalf("expected description fallback on POST /store/order, got %v", structs[2].Description)
	}

	fields, err := conn.DiscoverFields(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) == 0 {
		t.Fatal("expected fields, got 0")
	}

	// Verify specific fields across operations
	foundPetID := false
	foundPetName := false
	foundOrderQty := false
	foundOrderComplete := false
	for _, f := range fields {
		switch {
		case f.Table == "GET /pet/{petId}" && f.Name == "petId":
			foundPetID = true
			if f.Nullable {
				t.Errorf("expected petId to be non-nullable (required=true)")
			}
			if f.Type != "integer(int64)" {
				t.Errorf("expected integer(int64), got %q", f.Type)
			}
		case f.Table == "GET /pet/{petId}" && f.Name == "name":
			foundPetName = true
			if f.Nullable {
				t.Errorf("expected Pet.name to be non-nullable (in required)")
			}
		case f.Table == "POST /store/order" && f.Name == "quantity":
			foundOrderQty = true
			if f.Nullable {
				t.Errorf("expected Order.quantity to be non-nullable")
			}
		case f.Table == "POST /store/order" && f.Name == "complete":
			foundOrderComplete = true
			if !f.Nullable {
				t.Errorf("expected Order.complete to be nullable")
			}
		}
	}
	if !foundPetID || !foundPetName || !foundOrderQty || !foundOrderComplete {
		t.Fatalf("missing expected fields: petId=%v name=%v qty=%v complete=%v", foundPetID, foundPetName, foundOrderQty, foundOrderComplete)
	}

	stats, err := conn.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 0 {
		t.Fatalf("expected empty stats without error, got %v, %v", stats, err)
	}

	users, err := conn.DiscoverUsers(ctx, nil)
	if err != nil || len(users) != 0 {
		t.Fatalf("expected empty users without error, got %v, %v", users, err)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestOpenAPI_EffectiveScopeFiltering(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(sampleOpenAPI3JSON))
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "petstore",
		SpecURL:  srv.URL,
	})
	ctx := context.Background()

	// Filter by schema (tag) using []any (as unmarshaled from JSON)
	structs, err := conn.DiscoverStructures(ctx, map[string]any{
		"schemas": []any{"default"},
	})
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 1 || structs[0].Name != "POST /store/order" {
		t.Fatalf("expected only POST /store/order, got %+v", structs)
	}

	// Filter by tables using []string
	fields, err := conn.DiscoverFields(ctx, map[string]any{
		"tables": []string{"GET /pet/findByStatus"},
	})
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	for _, f := range fields {
		if f.Table != "GET /pet/findByStatus" {
			t.Fatalf("unexpected field table %q outside scope", f.Table)
		}
	}
	if len(fields) == 0 {
		t.Fatal("expected fields for GET /pet/findByStatus")
	}
}

func TestOpenAPI_YAML_LocalFile_And_CycleProtection(t *testing.T) {
	yamlSpec := `openapi: "3.0.0"
info:
  title: "Cycle YAML API"
  version: "0.1.0"
paths:
  /nodes:
    get:
      tags: ["graph"]
      summary: "List nodes"
      responses:
        "200":
          description: "ok"
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/Node"
components:
  schemas:
    Node:
      type: object
      required: ["id"]
      properties:
        id:
          type: string
        parent:
          $ref: "#/components/schemas/Node"
`
	tmpDir := t.TempDir()
	specPath := filepath.Join(tmpDir, "spec.yaml")
	if err := os.WriteFile(specPath, []byte(yamlSpec), 0600); err != nil {
		t.Fatalf("failed to write temp yaml: %v", err)
	}

	conn := NewConnector(Config{
		SpecFile: specPath,
	})
	ctx := context.Background()

	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "Cycle YAML API" || meta.Version != "0.1.0" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}

	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 1 || structs[0].Database != "cycle-yaml-api" {
		t.Fatalf("unexpected structures: %+v", structs)
	}

	fields, err := conn.DiscoverFields(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverFields failed with cyclic ref: %v", err)
	}
	if len(fields) != 2 {
		t.Fatalf("expected 2 fields (id, parent), got %d", len(fields))
	}
}

func TestSwagger2_JSON_Support(t *testing.T) {
	swagger2JSON := `{
  "swagger": "2.0",
  "info": {
    "title": "Legacy Swagger API",
    "version": "2.0.1"
  },
  "paths": {
    "/users": {
      "post": {
        "tags": ["users"],
        "summary": "Create user",
        "parameters": [
          {
            "name": "body",
            "in": "body",
            "required": true,
            "schema": { "$ref": "#/definitions/UserInput" }
          }
        ],
        "responses": {
          "201": {
            "description": "created",
            "schema": { "$ref": "#/definitions/UserOutput" }
          }
        }
      }
    }
  },
  "definitions": {
    "UserInput": {
      "type": "object",
      "required": ["email"],
      "properties": {
        "email": { "type": "string" }
      }
    },
    "UserOutput": {
      "type": "object",
      "properties": {
        "user_id": { "type": "string" }
      }
    }
  }
}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(swagger2JSON))
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "legacy-swagger",
		SpecURL:  srv.URL,
	})
	ctx := context.Background()

	fields, err := conn.DiscoverFields(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverFields failed for Swagger 2.0: %v", err)
	}
	if len(fields) != 2 {
		t.Fatalf("expected 2 fields (email, user_id), got %d: %+v", len(fields), fields)
	}
}
