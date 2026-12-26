package dbt

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"rl-probe/internal/domain"
)

func TestDbtConnector_DiscoveryAndScope(t *testing.T) {
	manifestPath := filepath.Join("..", "..", "..", "testdata", "dbt", "manifest.json")
	c := NewConnector(Config{ManifestPath: manifestPath})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "dbt" || meta.Version != "1.8.6" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	// All structures: 2 models + 1 source
	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 3 {
		t.Fatalf("expected 3 structures, got %+v (err=%v)", allStructs, err)
	}

	// Scoped to marts schema
	scope := map[string]any{"schemas": []string{"marts"}}
	scopedStructs, err := c.DiscoverStructures(ctx, scope)
	if err != nil || len(scopedStructs) != 1 || scopedStructs[0].Name != "orders" || scopedStructs[0].Type != "model" {
		t.Fatalf("unexpected scoped structures: %+v (err=%v)", scopedStructs, err)
	}

	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 3 {
		t.Fatalf("expected 3 fields on orders, got %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 16044 || stats[0].Size != 2097152 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}

	users, err := c.DiscoverUsers(ctx, nil)
	if err != nil || len(users) != 0 {
		t.Fatalf("expected 0 users, got %+v (err=%v)", users, err)
	}
}

func TestDbtConnector_MissingManifest(t *testing.T) {
	c := NewConnector(Config{ManifestPath: filepath.Join(t.TempDir(), "missing.json")})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrConnectivityError {
		t.Fatalf("expected ErrConnectivityError, got %v", err)
	}
}
