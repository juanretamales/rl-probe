package sftp

import (
	"context"
	"testing"
)

func TestConfigValidation(t *testing.T) {
	c := NewConnector(Config{})
	if err := c.Connect(context.Background()); err == nil {
		t.Fatalf("expected error when host is empty")
	}
	if c.basePath() != "/" {
		t.Fatalf("expected default basePath '/', got %q", c.basePath())
	}
}
