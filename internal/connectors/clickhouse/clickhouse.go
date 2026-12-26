package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
)

// Config holds configuration for a read-only ClickHouse HTTP connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	User     string
	Password string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for ClickHouse via its HTTP interface (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only ClickHouse connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
	}
}

func (c *Connector) resolveBaseURL() (string, error) {
	if strings.TrimSpace(c.cfg.BaseURL) != "" {
		u, err := url.Parse(strings.TrimSpace(c.cfg.BaseURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("clickhouse invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("clickhouse requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 8123
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "default"
}

type chJSONResponse struct {
	Data []map[string]any `json:"data"`
}

func (c *Connector) queryJSON(ctx context.Context, sqlQuery string) ([]map[string]any, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}

	u, err := url.Parse(base + "/")
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, "invalid clickhouse URL", nil)
	}
	q := u.Query()
	q.Set("readonly", "1")
	q.Set("default_format", "JSON")
	if db := c.normalizedDatabase(); db != "" {
		q.Set("database", db)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), strings.NewReader(sqlQuery))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to build clickhouse request", nil)
	}
	if c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach clickhouse endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read clickhouse response", nil)
	}
	if len(body) > maxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "clickhouse response exceeds maximum allowed size", nil)
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, domain.NewError(domain.ErrCredentialError, "clickhouse authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("clickhouse returned HTTP %d", resp.StatusCode), nil)
	}

	var parsed chJSONResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "invalid clickhouse JSON response", nil)
	}
	return parsed.Data, nil
}

// Connect verifies connectivity to ClickHouse.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies ClickHouse HTTP availability.
func (c *Connector) Ping(ctx context.Context) error {
	_, err := c.queryJSON(ctx, "SELECT 1 AS ok")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns ClickHouse server version metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	rows, err := c.queryJSON(ctx, "SELECT version() AS version")
	if err != nil {
		return nil, err
	}
	ver := "unknown"
	if len(rows) > 0 {
		if v, ok := rows[0]["version"].(string); ok && v != "" {
			ver = v
		}
	}
	return &connectors.Metadata{
		Name:    "clickhouse",
		Version: ver,
	}, nil
}

// DiscoverStructures returns tables and views from system.tables within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	rows, err := c.queryJSON(ctx, `
		SELECT database, name, engine, comment
		FROM system.tables
		WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
		ORDER BY database, name
	`)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(rows))
	for _, r := range rows {
		dbName := asString(r["database"])
		tableName := asString(r["name"])
		engine := asString(r["engine"])
		if dbName == "" || tableName == "" {
			continue
		}
		if !filter.AllowsObject(dbName, dbName, tableName) {
			continue
		}
		stType := "table"
		if strings.Contains(strings.ToLower(engine), "view") {
			stType = "view"
		}
		var desc *string
		if comment := asString(r["comment"]); comment != "" {
			desc = &comment
		}
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      dbName,
			Name:        tableName,
			Type:        stType,
			Description: desc,
		})
	}
	return out, nil
}

// DiscoverFields returns column metadata from system.columns within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	rows, err := c.queryJSON(ctx, `
		SELECT database, table, name, type, is_in_primary_key, default_expression, comment
		FROM system.columns
		WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
		ORDER BY database, table, position
	`)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0, len(rows))
	for _, r := range rows {
		dbName := asString(r["database"])
		tableName := asString(r["table"])
		colName := asString(r["name"])
		colType := asString(r["type"])
		if dbName == "" || tableName == "" || colName == "" {
			continue
		}
		if !filter.AllowsObject(dbName, dbName, tableName) {
			continue
		}
		var defVal *string
		if dv := asString(r["default_expression"]); dv != "" {
			defVal = &dv
		}
		var desc *string
		if cm := asString(r["comment"]); cm != "" {
			desc = &cm
		}
		out = append(out, connectors.Field{
			Database:     dbName,
			Schema:       dbName,
			Table:        tableName,
			Name:         colName,
			Type:         colType,
			Description:  desc,
			IsPK:         asInt64(r["is_in_primary_key"]) == 1,
			Nullable:     strings.HasPrefix(colType, "Nullable("),
			DefaultValue: defVal,
		})
	}
	return out, nil
}

// DiscoverStatistics returns row counts and byte sizes from system.tables.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	rows, err := c.queryJSON(ctx, `
		SELECT database, name, COALESCE(total_rows, 0) AS total_rows, COALESCE(total_bytes, 0) AS total_bytes
		FROM system.tables
		WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
		ORDER BY database, name
	`)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(rows))
	for _, r := range rows {
		dbName := asString(r["database"])
		tableName := asString(r["name"])
		if dbName == "" || tableName == "" {
			continue
		}
		if !filter.AllowsObject(dbName, dbName, tableName) {
			continue
		}
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   dbName,
			Table:    tableName,
			RowCount: asInt64(r["total_rows"]),
			Size:     asInt64(r["total_bytes"]),
		})
	}
	return out, nil
}

// DiscoverUsers returns ClickHouse users from system.users within effectiveScope.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.HasUsers && len(filter.Users) == 0 {
		return []connectors.User{}, nil
	}

	rows, err := c.queryJSON(ctx, "SELECT name, auth_type FROM system.users ORDER BY name")
	if err != nil {
		return nil, err
	}

	out := make([]connectors.User, 0, len(rows))
	for _, r := range rows {
		name := asString(r["name"])
		if name == "" || !filter.AllowsUser(name) {
			continue
		}
		authType := asString(r["auth_type"])
		out = append(out, connectors.User{
			Username:    name,
			HasPassword: authType != "" && authType != "no_password",
			Permissions: []string{},
		})
	}
	return out, nil
}

func asString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	case string:
		parsed, _ := strconv.ParseInt(n, 10, 64)
		return parsed
	default:
		return 0
	}
}
