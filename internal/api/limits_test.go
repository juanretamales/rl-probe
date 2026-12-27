package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/config"
	"rl-probe/internal/connectors"
	"rl-probe/internal/policy"
)

type pagedMockConn struct{}

func (m *pagedMockConn) Connect(ctx context.Context) error { return nil }
func (m *pagedMockConn) Ping(ctx context.Context) error    { return nil }
func (m *pagedMockConn) Close() error                      { return nil }
func (m *pagedMockConn) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	return &connectors.Metadata{Name: "mock", Version: "1.0"}, nil
}
func (m *pagedMockConn) DiscoverStructures(ctx context.Context, _ map[string]any) ([]connectors.Structure, error) {
	return []connectors.Structure{
		{Database: "db", Schema: "s", Name: "t3", Type: "table"},
		{Database: "db", Schema: "s", Name: "t1", Type: "table"},
		{Database: "db", Schema: "s", Name: "t2", Type: "table"},
	}, nil
}
func (m *pagedMockConn) DiscoverFields(ctx context.Context, _ map[string]any) ([]connectors.Field, error) {
	return nil, nil
}
func (m *pagedMockConn) DiscoverStatistics(ctx context.Context, _ map[string]any) ([]connectors.Statistic, error) {
	return nil, nil
}
func (m *pagedMockConn) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{{Username: "z"}, {Username: "a"}, {Username: "m"}}, nil
}

func TestQueryPaginationAndLimiterAndReadyInfo(t *testing.T) {
	cfg := &config.Config{
		Probe: config.ProbeConfig{ID: "p1"},
		Targets: []config.TargetConfig{{
			ID:        "tgt1",
			Connector: "postgresql",
			Capabilities: config.CapabilitiesConfig{
				Structures: true,
				Users:      true,
			},
			Scope: config.ScopeConfig{Mode: "all"},
		}},
	}
	engine := policy.NewEngine(cfg)
	reg := NewSimpleRegistry()
	reg.Register("tgt1", &pagedMockConn{})

	limiter := NewQueryLimiter(1)
	opts := QueryOptions{DefaultPageSize: 10, MaxPageSize: 2, Limiter: limiter}

	// Test pagination (limit=2, offset=1 -> sorted t1,t2,t3 -> returns t2,t3? no offset=1 len=2 -> t2,t3, has_more=false)
	h := QueryHandlerWithOptions(engine, nil, reg, opts)
	req := httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString(`{"target":"tgt1","resources":["structures"],"limit":2,"offset":1}`))
	rec := httptest.NewRecorder()
	h(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var qResp QueryResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &qResp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if qResp.Pagination == nil || qResp.Pagination.Total != 3 || qResp.Pagination.Limit != 2 || qResp.Pagination.Offset != 1 || qResp.Pagination.HasMore {
		t.Fatalf("unexpected pagination: %+v", qResp.Pagination)
	}

	// Test limiter saturation -> 429 RATE_LIMITED
	if !limiter.TryAcquire() {
		t.Fatalf("expected limiter slot to be free")
	}
	defer limiter.Release()
	rec429 := httptest.NewRecorder()
	h(rec429, httptest.NewRequest(http.MethodPost, "/v1/query", bytes.NewBufferString(`{"target":"tgt1","resources":["structures"]}`)))
	if rec429.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 when saturated, got %d", rec429.Code)
	}

	// Test ReadyHandlerWithInfo
	rh := ReadyHandlerWithInfo("1.0.0", "1")
	rRec := httptest.NewRecorder()
	rh(rRec, httptest.NewRequest(http.MethodGet, "/v1/health/ready", nil))
	if rRec.Header().Get("X-Probe-Min-RL-Version") != "1.0.0" {
		t.Fatalf("expected X-Probe-Min-RL-Version=1.0.0, got %q", rRec.Header().Get("X-Probe-Min-RL-Version"))
	}
}
