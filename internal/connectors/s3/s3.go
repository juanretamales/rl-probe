package s3

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
	emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

// Config holds configuration for a read-only S3 / MinIO connector.
type Config struct {
	TargetID  string
	BaseURL   string
	Host      string
	Port      int
	Bucket    string
	Region    string
	AccessKey string `json:"-" yaml:"-"`
	SecretKey string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for S3-compatible object storage (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
	nowFunc    func() time.Time
}

// NewConnector creates a new read-only S3/MinIO connector.
func NewConnector(cfg Config) *Connector {
	if strings.TrimSpace(cfg.Region) == "" {
		cfg.Region = "us-east-1"
	}
	return &Connector{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: defaultHTTPTimeout},
		nowFunc:    time.Now,
	}
}

func (c *Connector) resolveEndpoint() (string, error) {
	if strings.TrimSpace(c.cfg.BaseURL) != "" {
		u, err := url.Parse(strings.TrimSpace(c.cfg.BaseURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("s3 invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) != "" {
		port := c.cfg.Port
		if port <= 0 {
			port = 9000
		}
		return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
	}
	return fmt.Sprintf("https://s3.%s.amazonaws.com", c.cfg.Region), nil
}

func (c *Connector) doGetXML(ctx context.Context, rawURL string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create s3 request", nil)
	}
	if c.cfg.AccessKey != "" && c.cfg.SecretKey != "" {
		if err := c.signRequestV4(req); err != nil {
			return domain.NewError(domain.ErrQueryError, "failed to sign s3 request", nil)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach s3 endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read s3 response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "s3 response exceeds maximum allowed size", nil)
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "s3 authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("s3 returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := xml.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid s3 XML response", nil)
		}
	}
	return nil
}

type listAllBucketsResult struct {
	Buckets struct {
		Bucket []struct {
			Name string `xml:"Name"`
		} `xml:"Bucket"`
	} `xml:"Buckets"`
}

type listBucketResultV2 struct {
	Contents []struct {
		Key          string `xml:"Key"`
		Size         int64  `xml:"Size"`
		StorageClass string `xml:"StorageClass"`
	} `xml:"Contents"`
}

func (c *Connector) listBuckets(ctx context.Context) ([]string, error) {
	if strings.TrimSpace(c.cfg.Bucket) != "" {
		return []string{strings.TrimSpace(c.cfg.Bucket)}, nil
	}
	endpoint, err := c.resolveEndpoint()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	var res listAllBucketsResult
	if err := c.doGetXML(ctx, endpoint+"/", &res); err != nil {
		return nil, err
	}
	buckets := make([]string, 0, len(res.Buckets.Bucket))
	for _, b := range res.Buckets.Bucket {
		if b.Name != "" {
			buckets = append(buckets, b.Name)
		}
	}
	sort.Strings(buckets)
	return buckets, nil
}

func (c *Connector) listObjects(ctx context.Context, bucket string) ([]struct {
	Key          string
	Size         int64
	StorageClass string
}, error) {
	endpoint, err := c.resolveEndpoint()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	targetURL := fmt.Sprintf("%s/%s?list-type=2&max-keys=1000", endpoint, url.PathEscape(bucket))
	var res listBucketResultV2
	if err := c.doGetXML(ctx, targetURL, &res); err != nil {
		return nil, err
	}
	out := make([]struct {
		Key          string
		Size         int64
		StorageClass string
	}, 0, len(res.Contents))
	for _, obj := range res.Contents {
		out = append(out, struct {
			Key          string
			Size         int64
			StorageClass string
		}{
			Key:          obj.Key,
			Size:         obj.Size,
			StorageClass: obj.StorageClass,
		})
	}
	return out, nil
}

// Connect verifies S3/MinIO connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies S3/MinIO availability.
func (c *Connector) Ping(ctx context.Context) error {
	if strings.TrimSpace(c.cfg.Bucket) != "" {
		_, err := c.listObjects(ctx, strings.TrimSpace(c.cfg.Bucket))
		return err
	}
	_, err := c.listBuckets(ctx)
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns S3 connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "s3",
		Version: "v4",
	}, nil
}

type prefixAgg struct {
	count   int64
	bytes   int64
	formats map[string]bool
}

func (c *Connector) summarizeBucket(ctx context.Context, bucket string) (map[string]*prefixAgg, error) {
	objs, err := c.listObjects(ctx, bucket)
	if err != nil {
		return nil, err
	}
	aggs := make(map[string]*prefixAgg)
	for _, obj := range objs {
		prefix := "_root"
		if idx := strings.Index(obj.Key, "/"); idx > 0 {
			prefix = obj.Key[:idx]
		}
		agg, ok := aggs[prefix]
		if !ok {
			agg = &prefixAgg{formats: make(map[string]bool)}
			aggs[prefix] = agg
		}
		agg.count++
		agg.bytes += obj.Size
		ext := strings.TrimPrefix(strings.ToLower(path.Ext(obj.Key)), ".")
		if ext != "" {
			agg.formats[ext] = true
		}
	}
	return aggs, nil
}

// DiscoverStructures returns one Structure per allowed S3 bucket/top-level prefix.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	buckets, err := c.listBuckets(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0)
	for _, bucket := range buckets {
		if !filter.AllowsDatabase(bucket) && !filter.AllowsObject(bucket, bucket, bucket) {
			// Check database/schema against bucket
			if filter.HasDatabases && !filter.AllowsDatabase(bucket) {
				continue
			}
			if filter.HasSchemas && !filter.AllowsObject(bucket, bucket, "_any") {
				continue
			}
		}
		aggs, err := c.summarizeBucket(ctx, bucket)
		if err != nil {
			return nil, err
		}
		if len(aggs) == 0 {
			if filter.AllowsObject(bucket, bucket, bucket) {
				out = append(out, connectors.Structure{
					Database: bucket,
					Schema:   bucket,
					Name:     bucket,
					Type:     "bucket",
				})
			}
			continue
		}
		prefixes := make([]string, 0, len(aggs))
		for p := range aggs {
			prefixes = append(prefixes, p)
		}
		sort.Strings(prefixes)
		for _, p := range prefixes {
			if !filter.AllowsObject(bucket, bucket, p) {
				continue
			}
			out = append(out, connectors.Structure{
				Database: bucket,
				Schema:   bucket,
				Name:     p,
				Type:     "object_prefix",
			})
		}
	}
	return out, nil
}

// DiscoverFields returns standard object metadata fields for allowed S3 prefixes.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Field, 0, len(structs)*5)
	stdFields := []struct {
		name string
		typ  string
		pk   bool
	}{
		{"key", "string", true},
		{"size_bytes", "int64", false},
		{"last_modified", "timestamp", false},
		{"etag", "string", false},
		{"storage_class", "string", false},
	}
	for _, st := range structs {
		for _, sf := range stdFields {
			out = append(out, connectors.Field{
				Database: st.Database,
				Schema:   st.Schema,
				Table:    st.Name,
				Name:     sf.name,
				Type:     sf.typ,
				IsPK:     sf.pk,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns object count and total bytes per allowed S3 prefix/bucket.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	buckets, err := c.listBuckets(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0)
	for _, bucket := range buckets {
		if filter.HasDatabases && !filter.AllowsDatabase(bucket) {
			continue
		}
		aggs, err := c.summarizeBucket(ctx, bucket)
		if err != nil {
			return nil, err
		}
		if len(aggs) == 0 {
			if filter.AllowsObject(bucket, bucket, bucket) {
				out = append(out, connectors.Statistic{
					Database: bucket,
					Schema:   bucket,
					Table:    bucket,
					RowCount: 0,
					Size:     0,
				})
			}
			continue
		}
		prefixes := make([]string, 0, len(aggs))
		for p := range aggs {
			prefixes = append(prefixes, p)
		}
		sort.Strings(prefixes)
		for _, p := range prefixes {
			if !filter.AllowsObject(bucket, bucket, p) {
				continue
			}
			agg := aggs[p]
			out = append(out, connectors.Statistic{
				Database: bucket,
				Schema:   bucket,
				Table:    p,
				RowCount: agg.count,
				Size:     agg.bytes,
			})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (S3 Data API does not expose IAM users).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

func (c *Connector) signRequestV4(req *http.Request) error {
	u, err := url.Parse(req.URL.String())
	if err != nil {
		return err
	}
	now := c.nowFunc().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")

	req.Header.Set("Host", u.Host)
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", emptyPayloadSHA256)

	canonicalURI := u.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}
	canonicalQuery := u.Query().Encode()
	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n",
		u.Host, emptyPayloadSHA256, amzDate)
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders,
		signedHeaders,
		emptyPayloadSHA256,
	}, "\n")

	crHash := sha256Hex([]byte(canonicalRequest))
	credentialScope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, c.cfg.Region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		crHash,
	}, "\n")

	signingKey := getSignatureKey(c.cfg.SecretKey, dateStamp, c.cfg.Region, "s3")
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))
	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		c.cfg.AccessKey, credentialScope, signedHeaders, signature)
	req.Header.Set("Authorization", authHeader)
	return nil
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

func getSignatureKey(secret, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	return hmacSHA256(kService, "aws4_request")
}
