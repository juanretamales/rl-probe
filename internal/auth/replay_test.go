package auth_test

import (
	"testing"
	"time"

	"rl-probe/internal/auth"
)

func TestReplayProtection_Valid(t *testing.T) {
	rp := auth.NewReplayProtection(120) // 120 seconds clock skew

	timestamp := time.Now().Unix()
	nonce := "nonce1"

	err := rp.Validate(timestamp, nonce)
	if err != nil {
		t.Fatalf("expected valid request, got err: %v", err)
	}
}

func TestReplayProtection_Expired(t *testing.T) {
	rp := auth.NewReplayProtection(120)

	timestamp := time.Now().Unix() - 130 // 130 seconds ago, beyond 120s skew
	nonce := "nonce2"

	err := rp.Validate(timestamp, nonce)
	if err == nil {
		t.Fatalf("expected error for expired timestamp, got nil")
	}
}

func TestReplayProtection_Future(t *testing.T) {
	rp := auth.NewReplayProtection(120)

	timestamp := time.Now().Unix() + 130 // 130 seconds in the future
	nonce := "nonce3"

	err := rp.Validate(timestamp, nonce)
	if err == nil {
		t.Fatalf("expected error for future timestamp, got nil")
	}
}

func TestReplayProtection_ReusedNonce(t *testing.T) {
	rp := auth.NewReplayProtection(120)

	timestamp := time.Now().Unix()
	nonce := "nonce4"

	// First time should be OK
	err := rp.Validate(timestamp, nonce)
	if err != nil {
		t.Fatalf("expected valid request, got err: %v", err)
	}

	// Second time with same nonce should fail
	err = rp.Validate(timestamp, nonce)
	if err == nil {
		t.Fatalf("expected error for reused nonce, got nil")
	}
}
