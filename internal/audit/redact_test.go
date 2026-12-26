package audit_test

import (
	"encoding/json"
	"testing"

	"rl-probe/internal/audit"
)

func TestRedact_Headers(t *testing.T) {
	headers := map[string][]string{
		"Authorization":   {"Bearer secret-token-123"},
		"Cookie":          {"session_id=abcdef"},
		"X-RL-Secret": {"my-secret"},
		"Content-Type":    {"application/json"},
	}

	redacted := audit.RedactHeaders(headers)

	if redacted["Authorization"][0] != "***REDACTED***" {
		t.Errorf("expected Authorization to be redacted, got %s", redacted["Authorization"][0])
	}
	if redacted["Cookie"][0] != "***REDACTED***" {
		t.Errorf("expected Cookie to be redacted, got %s", redacted["Cookie"][0])
	}
	if redacted["X-RL-Secret"][0] != "***REDACTED***" {
		t.Errorf("expected X-RL-Secret to be redacted, got %s", redacted["X-RL-Secret"][0])
	}
	if redacted["Content-Type"][0] != "application/json" {
		t.Errorf("expected Content-Type to be preserved, got %s", redacted["Content-Type"][0])
	}
}

func TestRedact_JSONBody(t *testing.T) {
	body := []byte(`{
		"target": "db1",
		"password": "super-secret",
		"token": "abc-123",
		"capabilities": ["metadata"]
	}`)

	redactedBody := audit.RedactJSON(body)

	var parsed map[string]any
	json.Unmarshal(redactedBody, &parsed)

	if parsed["target"] != "db1" {
		t.Errorf("expected target to be db1, got %v", parsed["target"])
	}
	if parsed["password"] != "***REDACTED***" {
		t.Errorf("expected password to be redacted, got %v", parsed["password"])
	}
	if parsed["token"] != "***REDACTED***" {
		t.Errorf("expected token to be redacted, got %v", parsed["token"])
	}
}
