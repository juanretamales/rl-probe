package api_test

import (
	"testing"

	"rl-probe/internal/api"
)

func TestSimpleRegistry_RegisterAndGet(t *testing.T) {
	reg := api.NewSimpleRegistry()

	// Unregistered target returns nil, nil
	got, err := reg.GetConnector("nonexistent")
	if err != nil {
		t.Fatalf("expected nil error for unregistered target, got %v", err)
	}
	if got != nil {
		t.Fatalf("expected nil connector for unregistered target, got %v", got)
	}

	// Register and retrieve
	c1 := &mockConnector{}
	reg.Register("pg-prod", c1)

	got, err = reg.GetConnector("pg-prod")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if got != c1 {
		t.Errorf("expected registered connector instance, got %v", got)
	}

	// Overwrite existing registration
	c2 := &mockConnector{}
	reg.Register("pg-prod", c2)

	got, err = reg.GetConnector("pg-prod")
	if err != nil {
		t.Fatalf("expected nil error after overwrite, got %v", err)
	}
	if got != c2 {
		t.Errorf("expected overwritten connector instance, got %v", got)
	}
}
