package enrollment_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"

	"rl-probe/internal/auth"
	"rl-probe/internal/config"
	"rl-probe/internal/enrollment"
)

const sampleConfigYAML = `probe:
  id: probe-finanzas-01
server:
  listen_address: 0.0.0.0
  port: 9187
targets:
  - id: postgres-produccion
    connector: postgresql
    host: postgres01.internal
    port: 5432
    database: produccion
    scope:
      mode: restricted
      schemas:
        allow:
          - public
    capabilities:
      metadata: true
      structures: true
      fields: true
      sample_data: false
`

func writeTestConfig(t *testing.T, dir string) (*config.Config, string, []byte) {
	t.Helper()
	cfgPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(sampleConfigYAML), 0644); err != nil {
		t.Fatalf("failed to write test config.yaml: %v", err)
	}
	f, err := os.Open(cfgPath)
	if err != nil {
		t.Fatalf("failed to open test config.yaml: %v", err)
	}
	defer f.Close()

	cfg, err := config.Parse(f)
	if err != nil {
		t.Fatalf("failed to parse test config.yaml: %v", err)
	}
	return cfg, cfgPath, []byte(sampleConfigYAML)
}

func TestEnroll_SuccessAndPreservesConfig(t *testing.T) {
	dir := t.TempDir()
	cfg, cfgPath, originalYAML := writeTestConfig(t, dir)

	rlPub, _, err := enrollment.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	rlPubHex := hex.EncodeToString(rlPub)

	var receivedAuth string
	var receivedReq enrollment.EnrollRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("expected POST, got %s", r.Method)
		}
		if r.URL.Path != enrollment.EnrollPath {
			t.Fatalf("expected path %s, got %s", enrollment.EnrollPath, r.URL.Path)
		}
		receivedAuth = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&receivedReq); err != nil {
			t.Fatalf("failed to decode request body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(enrollment.EnrollResponse{
			KeyID:           "rl-key-v1",
			RLPublicKey: rlPubHex,
			Status:          "ACTIVE",
			ExpiresAt:       "2027-12-31T23:59:59Z",
		})
	}))
	defer srv.Close()

	resp, err := enrollment.Enroll(
		context.Background(),
		srv.URL,
		"rlp_enroll_secret_token",
		cfg,
		dir,
		enrollment.WithBaseURL("https://probe.internal:9187"),
	)
	if err != nil {
		t.Fatalf("Enroll failed: %v", err)
	}

	if receivedAuth != "Bearer rlp_enroll_secret_token" {
		t.Fatalf("expected Bearer token header, got %q", receivedAuth)
	}
	if receivedReq.ProbeID != "probe-finanzas-01" {
		t.Fatalf("expected probe_id probe-finanzas-01, got %q", receivedReq.ProbeID)
	}
	if receivedReq.BaseURL != "https://probe.internal:9187" {
		t.Fatalf("expected base_url https://probe.internal:9187, got %q", receivedReq.BaseURL)
	}
	if receivedReq.ProbeVersion != enrollment.DefaultProbeVersion {
		t.Fatalf("expected probe_version %q, got %q", enrollment.DefaultProbeVersion, receivedReq.ProbeVersion)
	}
	pubBytes, err := hex.DecodeString(receivedReq.ProbePublicKey)
	if err != nil || len(pubBytes) != ed25519.PublicKeySize {
		t.Fatalf("expected valid 32-byte hex probe_public_key, got %q (err=%v)", receivedReq.ProbePublicKey, err)
	}

	if resp.KeyID != "rl-key-v1" {
		t.Fatalf("expected KeyID rl-key-v1, got %q", resp.KeyID)
	}

	// Verify probe.key permissions on Unix-like systems and keypair consistency.
	privInfo, err := os.Stat(filepath.Join(dir, enrollment.PrivateKeyFile))
	if err != nil {
		t.Fatalf("probe.key missing: %v", err)
	}
	if runtime.GOOS != "windows" && privInfo.Mode().Perm() != 0600 {
		t.Fatalf("expected probe.key permissions 0600, got %o", privInfo.Mode().Perm())
	}

	loadedPriv, err := enrollment.LoadPrivateKey(dir)
	if err != nil {
		t.Fatalf("LoadPrivateKey failed: %v", err)
	}
	loadedPub := loadedPriv.Public().(ed25519.PublicKey)
	if hex.EncodeToString(loadedPub) != receivedReq.ProbePublicKey {
		t.Fatal("loaded public key does not match enrolled probe_public_key")
	}

	// Verify trusted_keys.json persistence.
	trusted, err := enrollment.LoadTrustedKeys(dir)
	if err != nil {
		t.Fatalf("LoadTrustedKeys failed: %v", err)
	}
	if len(trusted) != 1 {
		t.Fatalf("expected 1 trusted key, got %d", len(trusted))
	}
	if trusted[0].KeyID != "rl-key-v1" || trusted[0].PublicKey != rlPubHex || trusted[0].Status != "ACTIVE" || trusted[0].ExpiresAt != "2027-12-31T23:59:59Z" {
		t.Fatalf("unexpected trusted key persisted: %+v", trusted[0])
	}

	// Verify config.yaml was NOT modified.
	afterYAML, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("failed to read config.yaml: %v", err)
	}
	if !bytes.Equal(originalYAML, afterYAML) {
		t.Fatal("config.yaml was modified during Enroll")
	}
}

func TestEnroll_ReusesExistingKeypair(t *testing.T) {
	dir := t.TempDir()
	cfg, _, _ := writeTestConfig(t, dir)

	existingPub, existingPriv, err := enrollment.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	if err := enrollment.SaveKeypairAtomic(dir, existingPub, existingPriv); err != nil {
		t.Fatal(err)
	}

	var sentPub string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req enrollment.EnrollRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatal(err)
		}
		sentPub = req.ProbePublicKey
		_ = json.NewEncoder(w).Encode(enrollment.EnrollResponse{
			KeyID:           "rl-key-v1",
			RLPublicKey: hex.EncodeToString(existingPub),
		})
	}))
	defer srv.Close()

	if _, err := enrollment.Enroll(context.Background(), srv.URL, "rlp_enroll_123", cfg, dir); err != nil {
		t.Fatalf("Enroll failed: %v", err)
	}
	if sentPub != hex.EncodeToString(existingPub) {
		t.Fatalf("expected Enroll to reuse existing public key %s, got %s", hex.EncodeToString(existingPub), sentPub)
	}
}

func TestRotate_SuccessAndSignatureVerification(t *testing.T) {
	dir := t.TempDir()
	cfg, cfgPath, originalYAML := writeTestConfig(t, dir)

	oldPub, oldPriv, err := enrollment.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	if err := enrollment.SaveKeypairAtomic(dir, oldPub, oldPriv); err != nil {
		t.Fatal(err)
	}
	if err := enrollment.SaveTrustedKeysAtomic(dir, []enrollment.TrustedKey{{
		KeyID:     "rl-key-v1",
		PublicKey: "old-rl-pub",
		Status:    "ACTIVE",
		ExpiresAt: "2027-01-01T00:00:00Z",
	}}); err != nil {
		t.Fatal(err)
	}

	newRLPub, _, err := enrollment.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	newRLPubHex := hex.EncodeToString(newRLPub)

	var newProbePubFromReq string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("expected POST, got %s", r.Method)
		}
		if r.URL.Path != enrollment.RotateKeyPath {
			t.Fatalf("expected path %s, got %s", enrollment.RotateKeyPath, r.URL.Path)
		}

		probeID := r.Header.Get("X-RL-Probe-Id")
		tsStr := r.Header.Get("X-RL-Timestamp")
		nonce := r.Header.Get("X-RL-Nonce")
		sig := r.Header.Get("X-RL-Signature")

		if probeID != cfg.Probe.ID {
			t.Fatalf("expected X-RL-Probe-Id %q, got %q", cfg.Probe.ID, probeID)
		}
		ts, err := strconv.ParseInt(tsStr, 10, 64)
		if err != nil {
			t.Fatalf("invalid X-RL-Timestamp %q: %v", tsStr, err)
		}
		if nonce == "" {
			t.Fatal("expected non-empty X-RL-Nonce")
		}

		bodyBytes, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(bodyBytes)
		bodyHash := hex.EncodeToString(sum[:])

		if !auth.VerifySignatureEd25519(oldPub, r.Method, r.URL.Path, ts, nonce, bodyHash, sig) {
			t.Fatalf("ed25519 signature verification failed for rotate request (sig=%q)", sig)
		}

		var req enrollment.RotateRequest
		if err := json.Unmarshal(bodyBytes, &req); err != nil {
			t.Fatal(err)
		}
		newProbePubFromReq = req.ProbePublicKey

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(enrollment.RotateResponse{
			KeyID:           "rl-key-v2",
			RLPublicKey: newRLPubHex,
			Status:          "ACTIVE",
			ExpiresAt:       "2028-01-01T00:00:00Z",
		})
	}))
	defer srv.Close()

	resp, err := enrollment.Rotate(context.Background(), srv.URL, cfg, dir)
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if resp.KeyID != "rl-key-v2" {
		t.Fatalf("expected KeyID rl-key-v2, got %q", resp.KeyID)
	}

	if newProbePubFromReq == hex.EncodeToString(oldPub) {
		t.Fatal("expected Rotate to generate a brand new probe public key")
	}

	updatedPriv, err := enrollment.LoadPrivateKey(dir)
	if err != nil {
		t.Fatalf("LoadPrivateKey failed after Rotate: %v", err)
	}
	updatedPub := updatedPriv.Public().(ed25519.PublicKey)
	if hex.EncodeToString(updatedPub) != newProbePubFromReq {
		t.Fatal("persisted probe.key does not match rotated public key sent to server")
	}

	trusted, err := enrollment.LoadTrustedKeys(dir)
	if err != nil {
		t.Fatalf("LoadTrustedKeys failed: %v", err)
	}
	if len(trusted) != 2 {
		t.Fatalf("expected 2 trusted keys (GRACE + ACTIVE), got %d", len(trusted))
	}
	if trusted[0].KeyID != "rl-key-v1" || trusted[0].Status != "GRACE" {
		t.Fatalf("expected old key to transition to GRACE, got %+v", trusted[0])
	}
	if trusted[1].KeyID != "rl-key-v2" || trusted[1].Status != "ACTIVE" || trusted[1].PublicKey != newRLPubHex {
		t.Fatalf("expected new key to be ACTIVE, got %+v", trusted[1])
	}

	// Verify config.yaml was NOT modified.
	afterYAML, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("failed to read config.yaml: %v", err)
	}
	if !bytes.Equal(originalYAML, afterYAML) {
		t.Fatal("config.yaml was modified during Rotate")
	}
}

func TestRotate_ServerErrorDoesNotOverwriteKeys(t *testing.T) {
	dir := t.TempDir()
	cfg, _, _ := writeTestConfig(t, dir)

	oldPub, oldPriv, err := enrollment.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	if err := enrollment.SaveKeypairAtomic(dir, oldPub, oldPriv); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"detail":"revoked"}`, http.StatusUnauthorized)
	}))
	defer srv.Close()

	if _, err := enrollment.Rotate(context.Background(), srv.URL, cfg, dir); err == nil {
		t.Fatal("expected Rotate to fail on 401 response")
	}

	stillPriv, err := enrollment.LoadPrivateKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stillPriv, oldPriv) {
		t.Fatal("probe.key was modified despite Rotate failure")
	}
}
