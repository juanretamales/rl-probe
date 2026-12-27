package kinesis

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
	"sort"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
)

// Config holds configuration for a read-only AWS Kinesis Data Streams connector.
type Config struct {
	TargetID  string
	BaseURL   string
	Host      string
	Port      int
	Region    string
	Database  string
	AccessKey string `json:"-" yaml:"-"`
	SecretKey string `json:"-" yaml:"-"`
}

// Connector implements Read-Only V1 metadata discovery for AWS Kinesis (and LocalStack).
type Connector struct {
	cfg        Config
	httpClient *http.Client
	nowFunc    func() time.Time
}

// NewConnector creates a new Read-Only AWS Kinesis connector.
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
			return "", fmt.Errorf("kinesis invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) != "" {
		port := c.cfg.Port
		if port <= 0 {
			port = 4566
		}
		return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
	}
	return fmt.Sprintf("https://kinesis.%s.amazonaws.com", c.cfg.Region), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return c.cfg.Region
}

func (c *Connector) doAction(ctx context.Context, action string, reqBody any, dst any) error {
	endpoint, err := c.resolveEndpoint()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to encode kinesis request", nil)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/", bytes.NewReader(payload))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create kinesis request", nil)
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "Kinesis_20131202."+action)

	if c.cfg.AccessKey != "" && c.cfg.SecretKey != "" {
		if err := c.signRequestV4(req, payload); err != nil {
			return domain.NewError(domain.ErrQueryError, "failed to sign kinesis request", nil)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach kinesis endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read kinesis response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "kinesis response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "kinesis authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("kinesis returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid kinesis JSON response", nil)
		}
	}
	return nil
}

// Connect verifies Kinesis connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping executes ListStreams (Limit: 1) to verify Kinesis reachability.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doAction(ctx, "ListStreams", map[string]any{"Limit": 1}, &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Kinesis connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "kinesis",
		Version: "2013-12-02",
	}, nil
}

type listStreamsResponse struct {
	StreamNames    []string `json:"StreamNames"`
	HasMoreStreams bool     `json:"HasMoreStreams"`
}

type describeStreamSummaryResponse struct {
	StreamDescriptionSummary struct {
		StreamName           string `json:"StreamName"`
		StreamStatus         string `json:"StreamStatus"`
		OpenShardCount       int64  `json:"OpenShardCount"`
		RetentionPeriodHours int    `json:"RetentionPeriodHours"`
	} `json:"StreamDescriptionSummary"`
}

func (c *Connector) listAllStreams(ctx context.Context) ([]string, error) {
	var all []string
	var startName string
	for {
		req := map[string]any{"Limit": 100}
		if startName != "" {
			req["ExclusiveStartStreamName"] = startName
		}
		var resp listStreamsResponse
		if err := c.doAction(ctx, "ListStreams", req, &resp); err != nil {
			return nil, err
		}
		all = append(all, resp.StreamNames...)
		if !resp.HasMoreStreams || len(resp.StreamNames) == 0 {
			break
		}
		startName = resp.StreamNames[len(resp.StreamNames)-1]
	}
	sort.Strings(all)
	return all, nil
}

// DiscoverStructures lists Kinesis data streams in the configured region/account.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	streams, err := c.listAllStreams(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	db := c.normalizedDatabase()

	var out []connectors.Structure
	for _, s := range streams {
		if !filter.AllowsObject(db, "streams", s) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: db,
			Schema:   "streams",
			Name:     s,
			Type:     "stream",
		})
	}
	return out, nil
}

// DiscoverFields returns standard Kinesis record fields for each discovered stream.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structures, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	recordFields := []struct {
		name string
		typ  string
		pk   bool
	}{
		{name: "sequence_number", typ: "string", pk: true},
		{name: "partition_key", typ: "string"},
		{name: "data", typ: "bytes"},
		{name: "approximate_arrival_timestamp", typ: "timestamp"},
	}

	var out []connectors.Field
	for _, st := range structures {
		for _, rf := range recordFields {
			out = append(out, connectors.Field{
				Database: st.Database,
				Schema:   st.Schema,
				Table:    st.Name,
				Name:     rf.name,
				Type:     rf.typ,
				IsPK:     rf.pk,
				Nullable: false,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns open shard count for each discovered Kinesis stream.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structures, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structures))
	for _, st := range structures {
		var desc describeStreamSummaryResponse
		if err := c.doAction(ctx, "DescribeStreamSummary", map[string]any{"StreamName": st.Name}, &desc); err != nil {
			return nil, err
		}
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: desc.StreamDescriptionSummary.OpenShardCount,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in Read-Only V1 for Kinesis.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

func (c *Connector) signRequestV4(req *http.Request, payload []byte) error {
	now := c.nowFunc().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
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

	credentialScope := fmt.Sprintf("%s/%s/kinesis/aws4_request", dateStamp, c.cfg.Region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+c.cfg.SecretKey), dateStamp)
	kRegion := hmacSHA256(kDate, c.cfg.Region)
	kService := hmacSHA256(kRegion, "kinesis")
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		c.cfg.AccessKey, credentialScope, signedHeaders, signature,
	))
	return nil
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
