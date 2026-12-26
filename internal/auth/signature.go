package auth

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// GenerateSignature creates a canonical representation and signs it with HMAC-SHA256
// Canonical format: method + path + timestamp + nonce + body_hash
func GenerateSignature(secret, method, path string, timestamp int64, nonce, bodyHash string) string {
	canonicalString := fmt.Sprintf("%s%s%d%s%s", method, path, timestamp, nonce, bodyHash)
	
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(canonicalString))
	
	return "sha256=" + hex.EncodeToString(h.Sum(nil))
}

// VerifySignature compares the provided signature with the expected one
func VerifySignature(secret, method, path string, timestamp int64, nonce, bodyHash, providedSignature string) bool {
	expectedSignature := GenerateSignature(secret, method, path, timestamp, nonce, bodyHash)
	
	// Use hmac.Equal to prevent timing attacks
	return hmac.Equal([]byte(providedSignature), []byte(expectedSignature))
}

// GenerateSignatureEd25519 creates a canonical representation and signs it with an Ed25519 private key.
// Canonical format: method + path + timestamp + nonce + body_hash
func GenerateSignatureEd25519(privateKey ed25519.PrivateKey, method, path string, timestamp int64, nonce, bodyHash string) string {
	if len(privateKey) != ed25519.PrivateKeySize {
		return ""
	}
	canonicalString := fmt.Sprintf("%s%s%d%s%s", method, path, timestamp, nonce, bodyHash)
	sigBytes := ed25519.Sign(privateKey, []byte(canonicalString))
	return "ed25519=" + hex.EncodeToString(sigBytes)
}

// VerifySignatureEd25519 validates a signature using an Ed25519 public key
func VerifySignatureEd25519(publicKey []byte, method, path string, timestamp int64, nonce, bodyHash, providedSignature string) bool {
	canonicalString := fmt.Sprintf("%s%s%d%s%s", method, path, timestamp, nonce, bodyHash)
	
	const prefix = "ed25519="
	if len(providedSignature) <= len(prefix) || providedSignature[:len(prefix)] != prefix {
		return false
	}
	
	sigHex := providedSignature[len(prefix):]
	sigBytes, err := hex.DecodeString(sigHex)
	if err != nil {
		return false
	}
	
	if len(publicKey) != ed25519.PublicKeySize {
		return false
	}
	
	return ed25519.Verify(publicKey, []byte(canonicalString), sigBytes)
}
