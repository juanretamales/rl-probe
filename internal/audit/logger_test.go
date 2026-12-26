package audit_test

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"rl-probe/internal/audit"
	"rl-probe/internal/domain"
)

func TestAuditLog_MetadataMode(t *testing.T) {
	var buf bytes.Buffer
	logger := audit.NewLogger(&buf, nil, "", "metadata", "fail_open")

	record := audit.Record{
		Timestamp:    time.Now().UTC().Format(time.RFC3339),
		EventID:      "evt-123",
		RequestID:    "req-123",
		ProbeID:      "probe-1",
		KeyID:        "key-1",
		SourceIP:     "10.0.0.1",
		Endpoint:     "/v1/targets",
		Method:       "GET",
		Target:       "target-1",
		AllowedCaps:  []string{"metadata"},
		StatusCode:   200,
		Duration:     "15ms",
		ResponseBody: []byte(`{"targets":[]}`), // Should be omitted in metadata mode
	}

	err := logger.Write(record)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	logger.Close() // Wait for async write

	reader := csv.NewReader(&buf)
	reader.Comma = ';'
	parts, err := reader.Read()
	if err != nil {
		t.Fatalf("failed to read csv: %v", err)
	}

	if len(parts) != 8 {
		t.Fatalf("expected 8 CSV columns, got %d", len(parts))
	}

	if parts[0] != "evt-123" {
		t.Errorf("expected event_id evt-123, got %s", parts[0])
	}
	
	paramsStr := parts[4]
	var parsed map[string]any
	json.Unmarshal([]byte(paramsStr), &parsed)

	if _, exists := parsed["response_body"]; exists {
		t.Error("expected response_body to be omitted in metadata mode")
	}
}

func TestAuditLog_FullMode(t *testing.T) {
	var buf bytes.Buffer
	logger := audit.NewLogger(&buf, nil, "", "full", "fail_open")

	record := audit.Record{
		Timestamp:    time.Now().UTC().Format(time.RFC3339),
		EventID:      "evt-124",
		ResponseBody: []byte(`{"password":"secret"}`),
	}

	err := logger.Write(record)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	logger.Close() // Wait for async write

	reader := csv.NewReader(&buf)
	reader.Comma = ';'
	parts, err := reader.Read()
	if err != nil {
		t.Fatalf("failed to read csv: %v", err)
	}

	if len(parts) != 8 {
		t.Fatalf("expected 8 CSV columns, got %d", len(parts))
	}

	paramsStr := parts[4]
	var parsed map[string]any
	json.Unmarshal([]byte(paramsStr), &parsed)

	bodyStr, ok := parsed["response_body"].(string)
	if !ok {
		t.Fatal("expected response_body to be string")
	}

	if !strings.Contains(bodyStr, "***REDACTED***") {
		t.Errorf("expected response body to be redacted, got %s", bodyStr)
	}
}

func TestAuditLog_NoneMode(t *testing.T) {
	var buf bytes.Buffer
	logger := audit.NewLogger(&buf, nil, "", "none", "fail_open")

	record := audit.Record{EventID: "evt-125"}
	logger.Write(record)
	
	logger.Close()

	if buf.Len() > 0 {
		t.Errorf("expected no output in none mode, got %d bytes", buf.Len())
	}
}

type errWriter struct{}

func (errWriter) Write(p []byte) (int, error) {
	return 0, errors.New("simulated write error")
}

func TestAuditLog_FailClosedPropagatesWriteError(t *testing.T) {
	logger := audit.NewLogger(errWriter{}, nil, "", "metadata", "fail_closed")
	defer logger.Close()

	err := logger.Write(audit.Record{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		EventID:   "evt-fc-1",
		Endpoint:  "/v1/users",
	})
	if err == nil {
		t.Fatal("expected error in fail_closed mode when writer fails")
	}

	probeErr, ok := err.(*domain.ProbeError)
	if !ok || probeErr.Code != domain.ErrAuditWriteError {
		t.Fatalf("expected ProbeError with code %q, got %#v", domain.ErrAuditWriteError, err)
	}
}

func TestAuditLog_FailOpenIgnoresWriteError(t *testing.T) {
	logger := audit.NewLogger(errWriter{}, nil, "", "metadata", "fail_open")
	defer logger.Close()

	err := logger.Write(audit.Record{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		EventID:   "evt-fo-1",
		Endpoint:  "/v1/query",
	})
	if err != nil {
		t.Fatalf("expected nil error in fail_open mode, got %v", err)
	}
}
