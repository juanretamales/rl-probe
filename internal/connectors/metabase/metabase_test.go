package metabase

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestMetabaseConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "mb_secret_key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/health":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/api/session/properties":
			_, _ = w.Write([]byte(`{"version":{"tag":"v0.51.4"}}`))
		case "/api/dashboard":
			_, _ = w.Write([]byte(`[{"id":1,"name":"Executive Sales","description":"KPIs"}]`))
		case "/api/card":
			_, _ = w.Write([]byte(`[{
				"id": 10,
				"name": "Monthly Revenue",
				"description": "Revenue by month",
				"display": "line",
				"result_metadata": [
					{"name":"month","display_name":"Month","base_type":"type/DateTime"},
					{"name":"revenue","display_name":"Total Revenue","base_type":"type/Decimal"}
				]
			}]`))
		case "/api/user":
			_, _ = w.Write([]byte(`{"data":[{"email":"admin@example.org","is_active":true}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Token: "mb_secret_key"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "metabase" || meta.Version != "v0.51.4" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 structures (1 card + 1 dashboard), got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"cards"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || fields[0].Name != "month" || fields[1].Type != "type/Decimal" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 2 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}

	users, err := c.DiscoverUsers(ctx, nil)
	if err != nil || len(users) != 1 || users[0].Username != "admin@example.org" {
		t.Fatalf("unexpected users: %+v (err=%v)", users, err)
	}
}

func TestMetabaseConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
