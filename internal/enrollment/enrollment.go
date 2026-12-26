package enrollment

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"rl-probe/internal/auth"
	"rl-probe/internal/config"
)

const (
	PrivateKeyFile      = "probe.key"
	PublicKeyFile       = "probe.pub"
	TrustedKeysFile     = "trusted_keys.json"
	DefaultProbeVersion = "1.0.0"
	EnrollPath          = "/api/probes/enroll/"
	RotateKeyPath       = "/api/probes/rotate-key/"
	defaultHTTPTimeout  = 30 * time.Second
	maxResponseBytes    = 1 << 20 // 1 MiB
)

// TrustedKey represents a RL Catalog public key persisted in trusted_keys.json.
type TrustedKey struct {
	KeyID     string `json:"key_id"`
	PublicKey string `json:"public_key"`
	Status    string `json:"status"`
	ExpiresAt string `json:"expires_at,omitempty"`
}

// EnrollRequest is the JSON payload sent to POST /api/v1/probes/enroll/.
type EnrollRequest struct {
	ProbeID        string `json:"probe_id"`
	BaseURL        string `json:"base_url"`
	ProbeVersion   string `json:"probe_version"`
	ProbePublicKey string `json:"probe_public_key"`
}

// EnrollResponse is the JSON payload returned by POST /api/v1/probes/enroll/.
type EnrollResponse struct {
	KeyID           string `json:"key_id"`
	RLPublicKey string `json:"rl_public_key"`
	Status          string `json:"status,omitempty"`
	ExpiresAt       string `json:"expires_at,omitempty"`
}

// RotateRequest is the JSON payload sent to POST /api/v1/probes/rotate-key/.
type RotateRequest struct {
	ProbeID        string `json:"probe_id"`
	ProbePublicKey string `json:"probe_public_key"`
	ProbeVersion   string `json:"probe_version,omitempty"`
}

// RotateResponse is the JSON payload returned by POST /api/v1/probes/rotate-key/.
type RotateResponse struct {
	KeyID           string       `json:"key_id,omitempty"`
	RLPublicKey string       `json:"rl_public_key,omitempty"`
	Status          string       `json:"status,omitempty"`
	ExpiresAt       string       `json:"expires_at,omitempty"`
	TrustedKeys     []TrustedKey `json:"trusted_keys,omitempty"`
}

type options struct {
	baseURL      string
	probeVersion string
	httpClient   *http.Client
}

// Option configures Enroll or Rotate behavior.
type Option func(*options)

// WithBaseURL overrides the probe base_url advertised during enrollment.
func WithBaseURL(baseURL string) Option {
	return func(o *options) {
		o.baseURL = baseURL
	}
}

// WithProbeVersion overrides the probe_version sent to RL Catalog.
func WithProbeVersion(version string) Option {
	return func(o *options) {
		o.probeVersion = version
	}
}

// WithHTTPClient sets a custom HTTP client (useful for tests or custom TLS).
func WithHTTPClient(client *http.Client) Option {
	return func(o *options) {
		o.httpClient = client
	}
}

func applyOptions(opts []Option) options {
	o := options{
		probeVersion: DefaultProbeVersion,
		httpClient:   &http.Client{Timeout: defaultHTTPTimeout},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.httpClient == nil {
		o.httpClient = &http.Client{Timeout: defaultHTTPTimeout}
	}
	if o.probeVersion == "" {
		o.probeVersion = DefaultProbeVersion
	}
	return o
}

// GenerateKeypair creates a new Ed25519 keypair.
func GenerateKeypair() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

// EnsureKeypair loads an existing probe.key from keyDir, or generates and persists a new keypair if absent.
func EnsureKeypair(keyDir string) (ed25519.PublicKey, ed25519.PrivateKey, error) {
	if keyDir == "" {
		return nil, nil, errors.New("key directory is required")
	}

	priv, err := LoadPrivateKey(keyDir)
	if err == nil {
		pub := priv.Public().(ed25519.PublicKey)
		pubPath := filepath.Join(keyDir, PublicKeyFile)
		if _, statErr := os.Stat(pubPath); errors.Is(statErr, os.ErrNotExist) {
			if writeErr := writeFileAtomic(pubPath, []byte(hex.EncodeToString(pub)+"\n"), 0644); writeErr != nil {
				return nil, nil, fmt.Errorf("failed to write missing public key: %w", writeErr)
			}
		}
		return pub, priv, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}

	pub, priv, err := GenerateKeypair()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to generate ed25519 keypair: %w", err)
	}
	if err := SaveKeypairAtomic(keyDir, pub, priv); err != nil {
		return nil, nil, err
	}
	return pub, priv, nil
}

// LoadPrivateKey reads probe.key from keyDir (supports hex-encoded raw Ed25519 key or PKCS#8 PEM).
func LoadPrivateKey(keyDir string) (ed25519.PrivateKey, error) {
	privPath := filepath.Join(keyDir, PrivateKeyFile)
	raw, err := os.ReadFile(privPath)
	if err != nil {
		return nil, err
	}

	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "-----BEGIN ") {
		block, _ := pem.Decode([]byte(trimmed))
		if block == nil {
			return nil, errors.New("invalid PEM private key")
		}
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("failed to parse PKCS8 private key: %w", err)
		}
		edPriv, ok := parsed.(ed25519.PrivateKey)
		if !ok {
			return nil, errors.New("PEM key is not an Ed25519 private key")
		}
		return edPriv, nil
	}

	decoded, err := hex.DecodeString(trimmed)
	if err != nil {
		return nil, fmt.Errorf("failed to decode hex private key: %w", err)
	}
	if len(decoded) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("invalid ed25519 private key length: got %d, want %d", len(decoded), ed25519.PrivateKeySize)
	}
	return ed25519.PrivateKey(decoded), nil
}

// SaveKeypairAtomic atomically writes probe.key (0600) and probe.pub (0644) into keyDir.
func SaveKeypairAtomic(keyDir string, pub ed25519.PublicKey, priv ed25519.PrivateKey) error {
	if len(pub) != ed25519.PublicKeySize || len(priv) != ed25519.PrivateKeySize {
		return errors.New("invalid ed25519 keypair size")
	}
	if err := os.MkdirAll(keyDir, 0755); err != nil {
		return fmt.Errorf("failed to create key directory: %w", err)
	}

	privPath := filepath.Join(keyDir, PrivateKeyFile)
	pubPath := filepath.Join(keyDir, PublicKeyFile)

	if err := writeFileAtomic(privPath, []byte(hex.EncodeToString(priv)+"\n"), 0600); err != nil {
		return fmt.Errorf("failed to write private key: %w", err)
	}
	if err := writeFileAtomic(pubPath, []byte(hex.EncodeToString(pub)+"\n"), 0644); err != nil {
		return fmt.Errorf("failed to write public key: %w", err)
	}
	return nil
}

// LoadTrustedKeys reads trusted_keys.json from keyDir.
func LoadTrustedKeys(keyDir string) ([]TrustedKey, error) {
	path := filepath.Join(keyDir, TrustedKeysFile)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var keys []TrustedKey
	if err := json.Unmarshal(data, &keys); err != nil {
		return nil, fmt.Errorf("failed to parse %s: %w", TrustedKeysFile, err)
	}
	return keys, nil
}

// SaveTrustedKeysAtomic atomically persists trusted_keys.json into keyDir.
func SaveTrustedKeysAtomic(keyDir string, keys []TrustedKey) error {
	if err := os.MkdirAll(keyDir, 0755); err != nil {
		return fmt.Errorf("failed to create key directory: %w", err)
	}
	data, err := json.MarshalIndent(keys, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal trusted keys: %w", err)
	}
	data = append(data, '\n')
	return writeFileAtomic(filepath.Join(keyDir, TrustedKeysFile), data, 0644)
}

// Enroll registers the Probe with RL Catalog using a one-time enrollment token
// and persists RL's public key in trusted_keys.json without modifying config.yaml.
func Enroll(ctx context.Context, rlURL, token string, cfg *config.Config, keyDir string, opts ...Option) (*EnrollResponse, error) {
	if strings.TrimSpace(rlURL) == "" {
		return nil, errors.New("rl URL is required")
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("enrollment token is required")
	}
	if cfg == nil || strings.TrimSpace(cfg.Probe.ID) == "" {
		return nil, errors.New("probe.id is required in configuration")
	}
	if strings.TrimSpace(keyDir) == "" {
		return nil, errors.New("key directory is required")
	}

	o := applyOptions(opts)

	pub, _, err := EnsureKeypair(keyDir)
	if err != nil {
		return nil, err
	}

	payload := EnrollRequest{
		ProbeID:        cfg.Probe.ID,
		BaseURL:        resolveBaseURL(cfg, o.baseURL),
		ProbeVersion:   o.probeVersion,
		ProbePublicKey: hex.EncodeToString(pub),
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal enroll request: %w", err)
	}

	endpoint, err := buildEndpointURL(rlURL, EnrollPath)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("failed to create enroll request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))

	resp, err := o.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("enroll request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("failed to read enroll response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("enroll failed with status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var enrollResp EnrollResponse
	if err := json.Unmarshal(respBody, &enrollResp); err != nil {
		return nil, fmt.Errorf("failed to decode enroll response: %w", err)
	}
	if enrollResp.KeyID == "" || enrollResp.RLPublicKey == "" {
		return nil, errors.New("enroll response missing key_id or rl_public_key")
	}

	status := enrollResp.Status
	if status == "" {
		status = "ACTIVE"
	}
	trusted := []TrustedKey{{
		KeyID:     enrollResp.KeyID,
		PublicKey: enrollResp.RLPublicKey,
		Status:    status,
		ExpiresAt: enrollResp.ExpiresAt,
	}}
	if err := SaveTrustedKeysAtomic(keyDir, trusted); err != nil {
		return nil, err
	}

	return &enrollResp, nil
}

// Rotate generates a new Ed25519 keypair, signs POST /api/v1/probes/rotate-key/ with the
// current probe.key, and atomically updates probe.key, probe.pub, and trusted_keys.json.
func Rotate(ctx context.Context, rlURL string, cfg *config.Config, keyDir string, opts ...Option) (*RotateResponse, error) {
	if strings.TrimSpace(rlURL) == "" {
		return nil, errors.New("rl URL is required")
	}
	if cfg == nil || strings.TrimSpace(cfg.Probe.ID) == "" {
		return nil, errors.New("probe.id is required in configuration")
	}
	if strings.TrimSpace(keyDir) == "" {
		return nil, errors.New("key directory is required")
	}

	o := applyOptions(opts)

	currentPriv, err := LoadPrivateKey(keyDir)
	if err != nil {
		return nil, fmt.Errorf("failed to load current probe key: %w", err)
	}

	newPub, newPriv, err := GenerateKeypair()
	if err != nil {
		return nil, fmt.Errorf("failed to generate new ed25519 keypair: %w", err)
	}

	payload := RotateRequest{
		ProbeID:        cfg.Probe.ID,
		ProbePublicKey: hex.EncodeToString(newPub),
		ProbeVersion:   o.probeVersion,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal rotate request: %w", err)
	}

	endpoint, err := buildEndpointURL(rlURL, RotateKeyPath)
	if err != nil {
		return nil, err
	}

	timestamp := time.Now().UTC().Unix()
	nonce, err := generateNonce()
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(bodyBytes)
	bodyHash := hex.EncodeToString(sum[:])

	signature := auth.GenerateSignatureEd25519(currentPriv, http.MethodPost, endpoint.Path, timestamp, nonce, bodyHash)
	if signature == "" {
		return nil, errors.New("failed to sign rotate request with current probe key")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("failed to create rotate request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-RL-Probe-Id", cfg.Probe.ID)
	req.Header.Set("X-RL-Timestamp", strconv.FormatInt(timestamp, 10))
	req.Header.Set("X-RL-Nonce", nonce)
	req.Header.Set("X-RL-Signature", signature)

	resp, err := o.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("rotate request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("failed to read rotate response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("rotate failed with status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var rotateResp RotateResponse
	if len(bytes.TrimSpace(respBody)) > 0 {
		if err := json.Unmarshal(respBody, &rotateResp); err != nil {
			return nil, fmt.Errorf("failed to decode rotate response: %w", err)
		}
	}

	if err := SaveKeypairAtomic(keyDir, newPub, newPriv); err != nil {
		return nil, err
	}

	if err := updateTrustedKeys(keyDir, &rotateResp); err != nil {
		return nil, err
	}

	return &rotateResp, nil
}

func updateTrustedKeys(keyDir string, resp *RotateResponse) error {
	if len(resp.TrustedKeys) > 0 {
		return SaveTrustedKeysAtomic(keyDir, resp.TrustedKeys)
	}
	if resp.KeyID == "" || resp.RLPublicKey == "" {
		return nil
	}

	existing, err := LoadTrustedKeys(keyDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	status := resp.Status
	if status == "" {
		status = "ACTIVE"
	}

	updated := make([]TrustedKey, 0, len(existing)+1)
	replaced := false
	for _, k := range existing {
		if k.KeyID == resp.KeyID {
			updated = append(updated, TrustedKey{
				KeyID:     resp.KeyID,
				PublicKey: resp.RLPublicKey,
				Status:    status,
				ExpiresAt: resp.ExpiresAt,
			})
			replaced = true
		} else {
			if k.Status == "ACTIVE" && status == "ACTIVE" {
				k.Status = "GRACE"
			}
			updated = append(updated, k)
		}
	}
	if !replaced {
		updated = append(updated, TrustedKey{
			KeyID:     resp.KeyID,
			PublicKey: resp.RLPublicKey,
			Status:    status,
			ExpiresAt: resp.ExpiresAt,
		})
	}

	return SaveTrustedKeysAtomic(keyDir, updated)
}

func buildEndpointURL(baseURL, path string) (*url.URL, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid rl URL: %q", baseURL)
	}
	u.Path = strings.TrimRight(u.Path, "/") + path
	return u, nil
}

func resolveBaseURL(cfg *config.Config, override string) string {
	if strings.TrimSpace(override) != "" {
		return strings.TrimRight(strings.TrimSpace(override), "/")
	}
	port := cfg.Server.Port
	if port == 0 {
		port = 8080
	}
	host := strings.TrimSpace(cfg.Server.ListenAddress)
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("http://%s:%d", host, port)
}

func generateNonce() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("failed to generate nonce: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func writeFileAtomic(targetPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(targetPath)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, targetPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}
