package server_test

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"rl-probe/internal/auth"
	"rl-probe/internal/config"
	"rl-probe/internal/server"
)

func TestSecurityMiddleware_Success(t *testing.T) {
	cfg := &config.Config{
		Probe: config.ProbeConfig{ID: "test-probe"},
		Security: config.SecurityConfig{
			AllowedSources: []string{"192.168.1.0/24"},
			Authentication: config.AuthenticationConfig{
				KeyID:               "test-key",
				SecretFile:          "/tmp/secret",
				MaxClockSkewSeconds: 120,
			},
		},
	}

	middleware, err := server.NewSecurityMiddleware(cfg)
	if err != nil {
		t.Fatalf("failed to create middleware: %v", err)
	}

	nextHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	handler := middleware.RequireAuth(nextHandler)

	req := httptest.NewRequest("POST", "/v1/query", nil)
	// Mock IP to be within allowed CIDR
	req.RemoteAddr = "192.168.1.100:12345"

	timestamp := time.Now().Unix()
	nonce := "nonce-123"
	bodyHash := hex.EncodeToString(sha256.New().Sum(nil)) // hash of empty body

	// Generate valid signature using the mock secret inside the middleware ("mock-secret-for-v1")
	signature := auth.GenerateSignature("mock-secret-for-v1", "POST", "/v1/query", timestamp, nonce, bodyHash)

	req.Header.Set("X-RL-Probe-ID", "test-probe")
	req.Header.Set("X-RL-Key-ID", "test-key")
	req.Header.Set("X-RL-Timestamp", strconv.FormatInt(timestamp, 10))
	req.Header.Set("X-RL-Nonce", nonce)
	req.Header.Set("X-RL-Signature", signature)

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if status := rr.Code; status != http.StatusOK {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusOK)
	}
}

func TestSecurityMiddleware_InvalidIP(t *testing.T) {
	cfg := &config.Config{
		Security: config.SecurityConfig{
			AllowedSources: []string{"192.168.1.0/24"},
			Authentication: config.AuthenticationConfig{MaxClockSkewSeconds: 120},
		},
	}
	middleware, _ := server.NewSecurityMiddleware(cfg)
	handler := middleware.RequireAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))

	req := httptest.NewRequest("POST", "/v1/query", nil)
	req.RemoteAddr = "10.0.0.1:12345" // Not allowed

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if status := rr.Code; status != http.StatusForbidden {
		t.Errorf("handler returned wrong status code for invalid IP: got %v want %v", status, http.StatusForbidden)
	}
}
