package auth_test

import (
	"crypto/ed25519"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"rl-probe/internal/auth"
)

func TestVerifySignature_Valid(t *testing.T) {
	secret := "my-secret-key"
	method := "POST"
	path := "/v1/query"
	timestamp := time.Now().Unix()
	nonce := "1234567890abcdef"
	bodyHash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" // sha256 of empty string ""

	// Generate valid signature using the function to be tested (or manually for test)
	// For testing, we can use a helper or generate it directly
	signature := auth.GenerateSignature(secret, method, path, timestamp, nonce, bodyHash)

	valid := auth.VerifySignature(secret, method, path, timestamp, nonce, bodyHash, signature)
	if !valid {
		t.Fatal("expected signature to be valid, got invalid")
	}
}

func TestVerifySignature_Invalid(t *testing.T) {
	secret := "my-secret-key"
	method := "POST"
	path := "/v1/query"
	timestamp := time.Now().Unix()
	nonce := "1234567890abcdef"
	bodyHash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

	signature := auth.GenerateSignature(secret, method, path, timestamp, nonce, bodyHash)

	// Tamper with the path
	valid := auth.VerifySignature(secret, method, "/v1/other", timestamp, nonce, bodyHash, signature)
	if valid {
		t.Fatal("expected signature to be invalid, got valid")
	}
}

func TestVerifySignatureEd25519_Valid(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}

	method := "POST"
	path := "/v1/query"
	timestamp := time.Now().Unix()
	nonce := "1234567890abcdef"
	bodyHash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	canonicalString := fmt.Sprintf("%s%s%d%s%s", method, path, timestamp, nonce, bodyHash)

	sigBytes := ed25519.Sign(priv, []byte(canonicalString))
	providedSignature := "ed25519=" + hex.EncodeToString(sigBytes)

	valid := auth.VerifySignatureEd25519(pub, method, path, timestamp, nonce, bodyHash, providedSignature)
	if !valid {
		t.Fatal("expected ed25519 signature to be valid, got invalid")
	}
}

func TestVerifySignatureEd25519_Invalid(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}

	method := "POST"
	path := "/v1/query"
	timestamp := time.Now().Unix()
	nonce := "1234567890abcdef"
	bodyHash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	canonicalString := fmt.Sprintf("%s%s%d%s%s", method, path, timestamp, nonce, bodyHash)

	sigBytes := ed25519.Sign(priv, []byte(canonicalString))
	providedSignature := "ed25519=" + hex.EncodeToString(sigBytes)

	// Tamper with path
	valid := auth.VerifySignatureEd25519(pub, method, "/v1/other", timestamp, nonce, bodyHash, providedSignature)
	if valid {
		t.Fatal("expected ed25519 signature to be invalid, got valid")
	}
}

func TestGenerateSignatureEd25519_RoundTrip(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}

	method := "POST"
	path := "/api/v1/probes/rotate-key/"
	timestamp := time.Now().Unix()
	nonce := "abcdef1234567890"
	bodyHash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

	sig := auth.GenerateSignatureEd25519(priv, method, path, timestamp, nonce, bodyHash)
	if len(sig) <= len("ed25519=") || sig[:8] != "ed25519=" {
		t.Fatalf("expected signature with ed25519= prefix, got %q", sig)
	}

	if !auth.VerifySignatureEd25519(pub, method, path, timestamp, nonce, bodyHash, sig) {
		t.Fatal("expected round-trip ed25519 signature verification to succeed")
	}

	if auth.VerifySignatureEd25519(pub, "GET", path, timestamp, nonce, bodyHash, sig) {
		t.Fatal("expected verification to fail when method is tampered")
	}

	if empty := auth.GenerateSignatureEd25519(ed25519.PrivateKey([]byte("short")), method, path, timestamp, nonce, bodyHash); empty != "" {
		t.Fatalf("expected empty signature for invalid private key, got %q", empty)
	}
}
