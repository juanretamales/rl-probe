package prefect

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestPrefectConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer pnu_test_token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/health":
			_, _ = w.Write([]byte(`true`))
		case "/api/version":
			_, _ = w.Write([]byte(`"3.1.12"`))
		case "/api/flows/filter":
			_, _ = w.Write([]byte(`[{"id":"flow-1","name":"sync-catalog","tags":["prod"]}]`))
		case "/api/deployments/filter":
			_, _ = w.Write([]byte(`[{
				"id": "dep-1",
				"name": "sync-catalog/nightly",
				"flow_id": "flow-1",
				"description": "Nightly metadata sync",
				"parameter_openapi_schema": {
					"required": ["env"],
					"properties": {
						"env": {"type": "string", "description": "Target environment"},
						"dry_run": {"type": "boolean", "default": false}
					}
				}
			}]`))
		case "/api/flow_runs/count":
			_, _ = w.Write([]byte(`18`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Token: "pnu_test_token"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "prefect" || meta.Version != "3.1.12" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 structures (1 deployment + 1 flow), got %+v (err=%v)", allStructs, err)
	}

	depScope := map[string]any{"schemas": []string{"deployments"}}
	fields, err := c.DiscoverFields(ctx, depScope)
	if err != nil || len(fields) != 2 {
		t.Fatalf("expected 2 parameter fields, got %+v (err=%v)", fields, err)
	}
	if fields[0].Name != "dry_run" || !fields[0].Nullable || fields[1].Name != "env" || fields[1].Nullable {
		t.Fatalf("unexpected deployment fields: %+v", fields)
	}

	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 18 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestPrefectConnector_AuthError(t *testing.T) {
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
