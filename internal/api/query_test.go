package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/api"
	"rl-probe/internal/audit"
	"rl-probe/internal/config"
	"rl-probe/internal/connectors"
	"rl-probe/internal/policy"
)

// mockConnector implements connectors.Connector for testing
type mockConnector struct{}

func (m *mockConnector) Connect(ctx context.Context) error { return nil }
func (m *mockConnector) Ping(ctx context.Context) error    { return nil }
func (m *mockConnector) Close() error                      { return nil }

func (m *mockConnector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	return &connectors.Metadata{Version: "mock-1.0", Name: "mockdb"}, nil
}

func (m *mockConnector) DiscoverStructures(ctx context.Context, scope map[string]any) ([]connectors.Structure, error) {
	return []connectors.Structure{
		{Database: "mockdb", Schema: "public", Name: "mock_table", Type: "table"},
	}, nil
}

func (m *mockConnector) DiscoverFields(ctx context.Context, scope map[string]any) ([]connectors.Field, error) {
	return []connectors.Field{
		{Database: "mockdb", Schema: "public", Table: "mock_table", Name: "id", Type: "integer", IsPK: true, IsFK: false, Nullable: false},
	}, nil
}

func (m *mockConnector) DiscoverStatistics(ctx context.Context, scope map[string]any) ([]connectors.Statistic, error) {
	return []connectors.Statistic{
		{Database: "mockdb", Schema: "public", Table: "mock_table", RowCount: 15420, Size: 1048576},
	}, nil
}

func (m *mockConnector) DiscoverUsers(ctx context.Context, scope map[string]any) ([]connectors.User, error) {
	return []connectors.User{
		{Username: "mock_user", IsExpired: false, IsLocked: false, HasPassword: true, Inherits: true, ConnectionLimit: -1, Permissions: []string{"SUPERUSER"}},
	}, nil
}

func TestQueryHandler_Integration(t *testing.T) {
	cfg := &config.Config{
		Targets: []config.TargetConfig{
			{
				ID: "t1",
				Capabilities: config.CapabilitiesConfig{
					Metadata:   true,
					Structures: true,
					Fields:     true,
					Statistics: true,
					Users:      false,
				},
				Scope: config.ScopeConfig{
					Mode: "unrestricted",
				},
			},
		},
	}

	engine := policy.NewEngine(cfg)
	var buf bytes.Buffer
	auditLogger := audit.NewLogger(&buf, nil, "", "metadata", "fail_open")

	registry := api.NewSimpleRegistry()
	registry.Register("t1", &mockConnector{})

	handler := api.QueryHandler(engine, auditLogger, registry)

	reqBody := []byte(`{
		"target": "t1",
		"resources": ["metadata", "structures", "fields", "statistics", "users"]
	}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBuffer(reqBody))
	req.Header.Set("Content-Type", "application/json")
	
	// Mock middleware context if needed (e.g. ProbeID, RequestID)
	ctx := context.WithValue(req.Context(), "request_id", "req-123")
	req = req.WithContext(ctx)

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("expected 200 OK, got %d", rr.Code)
	}

	var resp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to parse response: %v", err)
	}

	if resp["partial"] != true {
		t.Error("expected partial to be true due to denied 'users' capability")
	}

	results, ok := resp["results"].(map[string]any)
	if !ok {
		t.Fatal("expected results block")
	}

	if _, ok := results["metadata"]; !ok {
		t.Error("expected metadata in results")
	}

	if _, ok := results["catalog"]; !ok {
		t.Error("expected catalog in results")
	} else {
		// Basic format check
		catalogMap, ok := results["catalog"].(map[string]any)
		if !ok || len(catalogMap) == 0 {
			t.Error("expected catalog to be a non-empty map")
		} else {
			dbNode, ok := catalogMap["mockdb"].(map[string]any)
			if !ok {
				t.Error("expected db node")
			} else {
				schemasNode := dbNode["schemas"].(map[string]any)
				schemaNode := schemasNode["public"].(map[string]any)
				tablesNode := schemaNode["tables"].(map[string]any)
				tableNode := tablesNode["mock_table"].(map[string]any)
				
				if tableNode["type"] != "table" {
					t.Error("expected table type to be 'table'")
				}
				
				if rowCount, ok := tableNode["row_count"].(float64); !ok || rowCount != 15420 {
					t.Errorf("expected row_count to be 15420, got %v", tableNode["row_count"])
				}

				if sizeBytes, ok := tableNode["size_bytes"].(float64); !ok || sizeBytes != 1048576 {
					t.Errorf("expected size_bytes to be 1048576, got %v", tableNode["size_bytes"])
				}
				
				fieldsList := tableNode["fields"].([]any)
				fieldMap := fieldsList[0].(map[string]any)
				if fieldMap["is_pk"] != true {
					t.Error("expected field to be pk")
				}
			}
		}
	}
}
