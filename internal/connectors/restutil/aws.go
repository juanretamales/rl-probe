package restutil

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"rl-probe/internal/domain"
)

// AWSJSONConfig configures an AWS JSON-RPC 1.1 request (used by Glue, Athena, SageMaker, etc.).
type AWSJSONConfig struct {
	BaseURL      string
	Host         string
	Port         int
	DefaultPort  int
	Region       string
	Service      string
	SigningName  string // optional override for SigV4 service name (defaults to Service)
	TargetPrefix string
	ContentType  string
	AccessKey    string
	SecretKey    string
	EngineName   string
}

// ResolveAWSEndpoint resolves the HTTP(S) endpoint for an AWS service or local emulator (e.g., Moto).
func ResolveAWSEndpoint(cfg AWSJSONConfig) (string, error) {
	if strings.TrimSpace(cfg.BaseURL) != "" {
		u, err := url.Parse(strings.TrimSpace(cfg.BaseURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("%s invalid base_url", cfg.EngineName)
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(cfg.Host) != "" {
		port := cfg.Port
		if port <= 0 {
			port = cfg.DefaultPort
		}
		if port <= 0 {
			port = 5000
		}
		return fmt.Sprintf("http://%s:%d", strings.TrimSpace(cfg.Host), port), nil
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = "us-east-1"
	}
	return fmt.Sprintf("https://%s.%s.amazonaws.com", cfg.Service, region), nil
}

// DoAWSJSON executes an AWS JSON-RPC POST request with optional SigV4 signing.
func DoAWSJSON(ctx context.Context, client *http.Client, cfg AWSJSONConfig, action string, reqBody any, dst any) error {
	endpoint, err := ResolveAWSEndpoint(cfg)
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("failed to encode %s request", cfg.EngineName), nil)
	}
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/", bytes.NewReader(payload))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("failed to create %s request", cfg.EngineName), nil)
	}
	ct := cfg.ContentType
	if ct == "" {
		ct = "application/x-amz-json-1.1"
	}
	req.Header.Set("Content-Type", ct)
	req.Header.Set("X-Amz-Target", cfg.TargetPrefix+"."+action)

	if cfg.AccessKey != "" && cfg.SecretKey != "" {
		region := strings.TrimSpace(cfg.Region)
		if region == "" {
			region = "us-east-1"
		}
		signingSvc := cfg.SigningName
		if signingSvc == "" {
			signingSvc = cfg.Service
		}
		SignAWSV4(req, payload, region, signingSvc, cfg.AccessKey, cfg.SecretKey, time.Now())
	}

	resp, err := client.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, fmt.Sprintf("failed to reach %s endpoint", cfg.EngineName), nil)
	}
	defer resp.Body.Close()

	const maxBytes = 16 * 1024 * 1024
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("failed to read %s response", cfg.EngineName), nil)
	}
	if len(body) > maxBytes {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("%s response exceeds maximum allowed size", cfg.EngineName), nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, fmt.Sprintf("%s authentication failed", cfg.EngineName), nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("%s returned HTTP %d: %s", cfg.EngineName, resp.StatusCode, strings.TrimSpace(string(body))), nil)
	}
	if dst != nil && len(body) > 0 {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, fmt.Sprintf("invalid %s JSON response", cfg.EngineName), nil)
		}
	}
	return nil
}

// SignAWSV4 signs an AWS JSON-RPC HTTP request using Signature Version 4.
func SignAWSV4(req *http.Request, payload []byte, region, service, accessKey, secretKey string, now time.Time) {
	utc := now.UTC()
	amzDate := utc.Format("20060102T150405Z")
	dateStamp := utc.Format("20060102")
	payloadHash := sha256Hex(payload)

	req.Header.Set("Host", req.URL.Host)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	canonicalHeaders := fmt.Sprintf("content-type:%s\nhost:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\nx-amz-target:%s\n",
		req.Header.Get("Content-Type"),
		req.URL.Host,
		payloadHash,
		amzDate,
		req.Header.Get("X-Amz-Target"),
	)
	signedHeaders := "content-type;host;x-amz-content-sha256;x-amz-date;x-amz-target"
	canonicalRequest := strings.Join([]string{
		req.Method,
		"/",
		"",
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/%s/aws4_request", dateStamp, region, service)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, credentialScope, signedHeaders, signature,
	))
}

func sha256Hex(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}
