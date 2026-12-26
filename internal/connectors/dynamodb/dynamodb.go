package dynamodb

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

// Config holds configuration for a read-only AWS DynamoDB / DynamoDB Local connector.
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

// Connector implements connectors.Connector for DynamoDB (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
	nowFunc    func() time.Time
}

// NewConnector creates a new read-only DynamoDB connector.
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
			return "", fmt.Errorf("dynamodb invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) != "" {
		port := c.cfg.Port
		if port <= 0 {
			port = 8000
		}
		return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
	}
	return fmt.Sprintf("https://dynamodb.%s.amazonaws.com", c.cfg.Region), nil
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
		return domain.NewError(domain.ErrQueryError, "failed to encode dynamodb request", nil)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/", bytes.NewReader(payload))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create dynamodb request", nil)
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+action)

	if c.cfg.AccessKey != "" && c.cfg.SecretKey != "" {
		if err := c.signRequestV4(req, payload); err != nil {
			return domain.NewError(domain.ErrQueryError, "failed to sign dynamodb request", nil)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach dynamodb endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read dynamodb response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "dynamodb response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "dynamodb authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("dynamodb returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid dynamodb JSON response", nil)
		}
	}
	return nil
}

// Connect verifies DynamoDB connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping executes ListTables (Limit: 1) to verify DynamoDB reachability.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doAction(ctx, "ListTables", map[string]any{"Limit": 1}, &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns DynamoDB connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "dynamodb",
		Version: "2012-08-10",
	}, nil
}

func (c *Connector) listTables(ctx context.Context) ([]string, error) {
	var resp struct {
		TableNames []string `json:"TableNames"`
	}
	if err := c.doAction(ctx, "ListTables", map[string]any{"Limit": 100}, &resp); err != nil {
		return nil, err
	}
	sort.Strings(resp.TableNames)
	return resp.TableNames, nil
}

type describeTableResp struct {
	Table struct {
		TableName            string `json:"TableName"`
		ItemCount            int64  `json:"ItemCount"`
		TableSizeBytes       int64  `json:"TableSizeBytes"`
		AttributeDefinitions []struct {
			AttributeName string `json:"AttributeName"`
			AttributeType string `json:"AttributeType"`
		} `json:"AttributeDefinitions"`
		KeySchema []struct {
			AttributeName string `json:"AttributeName"`
			KeyType       string `json:"KeyType"`
		} `json:"KeySchema"`
	} `json:"Table"`
}

func (c *Connector) describeTable(ctx context.Context, tableName string) (*describeTableResp, error) {
	var resp describeTableResp
	if err := c.doAction(ctx, "DescribeTable", map[string]any{"TableName": tableName}, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// DiscoverStructures returns DynamoDB tables within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	tables, err := c.listTables(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(tables))
	for _, tbl := range tables {
		if !filter.AllowsObject(dbName, "tables", tbl) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "tables",
			Name:     tbl,
			Type:     "table",
		})
	}
	return out, nil
}

// DiscoverFields returns KeySchema and AttributeDefinitions for allowed DynamoDB tables.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, st := range structs {
		desc, err := c.describeTable(ctx, st.Name)
		if err != nil {
			return nil, err
		}
		pkSet := make(map[string]string)
		for _, ks := range desc.Table.KeySchema {
			pkSet[ks.AttributeName] = ks.KeyType
		}
		for _, attr := range desc.Table.AttributeDefinitions {
			typ := mapDynamoType(attr.AttributeType)
			keyType, isPK := pkSet[attr.AttributeName]
			var dPtr *string
			if isPK {
				d := "KeyType=" + keyType
				dPtr = &d
			}
			out = append(out, connectors.Field{
				Database:    st.Database,
				Schema:      st.Schema,
				Table:       st.Name,
				Name:        attr.AttributeName,
				Type:        typ,
				Description: dPtr,
				IsPK:        isPK,
				Nullable:    !isPK,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns ItemCount and TableSizeBytes for allowed DynamoDB tables.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(structs))
	for _, st := range structs {
		desc, err := c.describeTable(ctx, st.Name)
		if err != nil {
			return nil, err
		}
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: desc.Table.ItemCount,
			Size:     desc.Table.TableSizeBytes,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

func mapDynamoType(t string) string {
	switch t {
	case "S":
		return "string"
	case "N":
		return "number"
	case "B":
		return "binary"
	default:
		return t
	}
}

func (c *Connector) signRequestV4(req *http.Request, payload []byte) error {
	u, err := url.Parse(req.URL.String())
	if err != nil {
		return err
	}
	now := c.nowFunc().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	payloadHash := sha256Hex(payload)

	req.Header.Set("Host", u.Host)
	req.Header.Set("x-amz-date", amzDate)

	canonicalHeaders := fmt.Sprintf("content-type:%s\nhost:%s\nx-amz-date:%s\nx-amz-target:%s\n",
		req.Header.Get("Content-Type"), u.Host, amzDate, req.Header.Get("X-Amz-Target"))
	signedHeaders := "content-type;host;x-amz-date;x-amz-target"

	canonicalRequest := strings.Join([]string{
		req.Method,
		"/",
		"",
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/dynamodb/aws4_request", dateStamp, c.cfg.Region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+c.cfg.SecretKey), dateStamp)
	kRegion := hmacSHA256(kDate, c.cfg.Region)
	kService := hmacSHA256(kRegion, "dynamodb")
	signingKey := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))

	auth := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		c.cfg.AccessKey, credentialScope, signedHeaders, signature)
	req.Header.Set("Authorization", auth)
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
