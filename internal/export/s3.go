package export

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"rl-probe/internal/audit"
)

// S3Exporter uploads daily audit records in JSONL format to an S3-compatible object store
// using pure Go stdlib AWS Signature V4.
type S3Exporter struct {
	endpoint  string
	bucket    string
	prefix    string
	region    string
	accessKey string
	secretKey string
	client    *http.Client
	nowFunc   func() time.Time
}

// NewS3Exporter creates a new S3-compatible exporter.
func NewS3Exporter(endpoint, bucket, prefix, region, accessKey, secretKey string, timeout time.Duration) (*S3Exporter, error) {
	if bucket == "" {
		return nil, fmt.Errorf("s3 bucket is required")
	}
	if accessKey == "" || secretKey == "" {
		return nil, fmt.Errorf("s3 credentials are required")
	}
	if region == "" {
		region = "us-east-1"
	}
	if timeout <= 0 {
		timeout = defaultExportTimeout
	}

	return &S3Exporter{
		endpoint:  strings.TrimRight(endpoint, "/"),
		bucket:    bucket,
		prefix:    strings.Trim(prefix, "/"),
		region:    region,
		accessKey: accessKey,
		secretKey: secretKey,
		client:    &http.Client{Timeout: timeout},
		nowFunc:   time.Now,
	}, nil
}

// Name returns the exporter identifier.
func (e *S3Exporter) Name() string {
	return "s3"
}

// Export marshals records to JSONL and PUTs <prefix>/audit_<date>.jsonl to S3 with AWS SigV4.
func (e *S3Exporter) Export(ctx context.Context, date string, records []audit.Record) error {
	if len(records) == 0 {
		return nil
	}
	if date == "" {
		date = e.nowFunc().UTC().Format("20060102")
	}

	payload, err := marshalNDJSON(records)
	if err != nil {
		return err
	}

	objectKey := fmt.Sprintf("audit_%s.jsonl", date)
	if e.prefix != "" {
		objectKey = e.prefix + "/" + objectKey
	}

	var targetURL string
	if e.endpoint != "" {
		targetURL = fmt.Sprintf("%s/%s/%s", e.endpoint, e.bucket, objectKey)
	} else {
		targetURL = fmt.Sprintf("https://%s.s3.%s.amazonaws.com/%s", e.bucket, e.region, objectKey)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, targetURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("s3 failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-ndjson")

	if err := e.signRequestV4(req, payload); err != nil {
		return fmt.Errorf("s3 failed to sign request: %w", err)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return fmt.Errorf("s3 upload failed: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("s3 upload failed with HTTP status %d", resp.StatusCode)
	}

	return nil
}

func (e *S3Exporter) signRequestV4(req *http.Request, payload []byte) error {
	u, err := url.Parse(req.URL.String())
	if err != nil {
		return err
	}

	now := e.nowFunc().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")

	payloadSum := sha256.Sum256(payload)
	payloadHash := hex.EncodeToString(payloadSum[:])

	canonicalURI := u.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}

	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n",
		u.Host, payloadHash, amzDate)

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		"", // canonical query string
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	crSum := sha256.Sum256([]byte(canonicalRequest))
	credentialScope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, e.region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		hex.EncodeToString(crSum[:]),
	}, "\n")

	signingKey := deriveSigningKey(e.secretKey, dateStamp, e.region, "s3")
	signature := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		e.accessKey, credentialScope, signedHeaders, signature)

	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", payloadHash)
	req.Header.Set("Authorization", authHeader)
	return nil
}

func deriveSigningKey(secretKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte(service))
	return hmacSHA256(kService, []byte("aws4_request"))
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}
