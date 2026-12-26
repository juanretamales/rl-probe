package bigquery

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestBigQueryConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer bq_oauth_tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/projects/my-gcp-proj/datasets":
			_, _ = w.Write([]byte(`{"datasets":[{"datasetReference":{"datasetId":"analytics"}},{"datasetReference":{"datasetId":"raw"}}]}`))
		case "/projects/my-gcp-proj/datasets/analytics/tables":
			_, _ = w.Write([]byte(`{"tables":[{"tableReference":{"tableId":"orders"},"type":"TABLE"}]}`))
		case "/projects/my-gcp-proj/datasets/raw/tables":
			_, _ = w.Write([]byte(`{"tables":[{"tableReference":{"tableId":"events"},"type":"VIEW"}]}`))
		case "/projects/my-gcp-proj/datasets/analytics/tables/orders":
			_, _ = w.Write([]byte(`{
				"numRows": "95000",
				"numBytes": "2097152",
				"schema": {
					"fields": [
						{"name": "order_id", "type": "INT64", "mode": "REQUIRED"},
						{"name": "customer", "type": "RECORD", "mode": "NULLABLE", "fields": [
							{"name": "email", "type": "STRING", "mode": "NULLABLE"}
						]}
					]
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, ProjectID: "my-gcp-proj", Token: "bq_oauth_tok"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "bigquery" || meta.Version != "v2" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 structures, got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"analytics"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 3 || fields[0].Nullable || fields[2].Name != "customer.email" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 95000 || stats[0].Size != 2097152 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestBigQueryConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, ProjectID: "my-gcp-proj"})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
