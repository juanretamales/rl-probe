package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/domain"
)

func TestMCP_ToolsList_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("expected POST JSON-RPC, got %s", r.Method)
		}
		var req jsonRPCRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode JSON-RPC request: %v", err)
		}
		if req.Method != "tools/list" {
			t.Fatalf("strictly read-only tools/list expected, got %q", req.Method)
		}

		w.Header().Set("Content-Type", "application/json")
		cursor, _ := req.Params["cursor"].(string)
		if cursor == "" {
			_, _ = w.Write([]byte(`{
				"jsonrpc": "2.0",
				"id": 1,
				"result": {
					"tools": [
						{
							"name": "query_customers",
							"description": "Read-only customer lookup",
							"inputSchema": {
								"type": "object",
								"properties": {
									"customer_id": {"type": "string", "description": "Customer UUID"},
									"limit": {"type": "integer", "description": "Max rows"}
								},
								"required": ["customer_id"]
							}
						}
					],
					"nextCursor": "c2"
				}
			}`))
			return
		}

		_, _ = w.Write([]byte(`{
			"jsonrpc": "2.0",
			"id": 1,
			"result": {
				"tools": [
					{
						"name": "list_invoices",
						"description": "List billing invoices",
						"inputSchema": {
							"type": "object",
							"properties": {
								"status": {"type": "string"}
							}
						}
					}
				]
			}
		}`))
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "crm-mcp",
		Endpoint: srv.URL,
		Database: "crm_tools",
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
	if meta.Name != "mcp" {
		t.Errorf("expected meta.Name=mcp, got %s", meta.Name)
	}

	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 2 {
		t.Fatalf("expected 2 tools across pages, got %d", len(structs))
	}
	// Sorted alphabetically: list_invoices, query_customers
	if structs[0].Name != "list_invoices" || structs[0].Type != "tool" || structs[0].Schema != "tools" {
		t.Errorf("unexpected first tool structure: %+v", structs[0])
	}

	fields, err := conn.DiscoverFields(ctx, map[string]any{
		"tables": []string{"query_customers"},
	})
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 2 {
		t.Fatalf("expected 2 fields for query_customers, got %d", len(fields))
	}
	// Sorted: customer_id (required -> Nullable=false), limit (optional -> Nullable=true)
	if fields[0].Name != "customer_id" || fields[0].Nullable {
		t.Errorf("expected customer_id with Nullable=false, got %+v", fields[0])
	}
	if fields[1].Name != "limit" || !fields[1].Nullable {
		t.Errorf("expected limit with Nullable=true, got %+v", fields[1])
	}
}

func TestMCP_ContextCancellationAndErrorHygiene(t *testing.T) {
	secret := "mcp-bearer-secret-777"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	conn := NewConnector(Config{
		TargetID: "mcp",
		Endpoint: srv.URL,
		Token:    secret,
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := conn.Ping(ctx)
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
