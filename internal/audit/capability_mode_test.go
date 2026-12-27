package audit

import (
	"errors"
	"testing"

	"rl-probe/internal/domain"
)

type failingWriter struct{}

func (f failingWriter) Write(p []byte) (int, error) {
	return 0, errors.New("disk full")
}

func TestCapabilityGranularFailureModes(t *testing.T) {
	logger := NewLogger(failingWriter{}, nil, "", "metadata", "fail_open")
	defer logger.Close()

	logger.SetCapabilityFailureModes(map[string]string{
		"users": "fail_closed",
	})

	// Global is fail_open, so metadata should not fail the caller.
	if err := logger.Write(Record{
		EventID:       "e1",
		RequestedCaps: []string{"metadata"},
	}); err != nil {
		t.Fatalf("expected fail_open for metadata, got %v", err)
	}

	// users is overridden to fail_closed, so Write must return ErrAuditWriteError.
	err := logger.Write(Record{
		EventID:       "e2",
		RequestedCaps: []string{"users"},
	})
	if err == nil {
		t.Fatalf("expected ErrAuditWriteError for users under fail_closed")
	}
	var probeErr *domain.ProbeError
	if !errors.As(err, &probeErr) || probeErr.Code != domain.ErrAuditWriteError {
		t.Fatalf("expected ErrAuditWriteError, got %v", err)
	}
}
