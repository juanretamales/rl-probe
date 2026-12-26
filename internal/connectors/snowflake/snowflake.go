package snowflake

import (
	"bytes"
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

// Config holds configuration for a read-only Snowflake SQL REST API v2 connector.
type Config struct {
	TargetID  string
	BaseURL   string
	Host      string // e.g. "<account>.snowflakecomputing.com"
	Database  string
	Warehouse string
	Role      string
	Token     string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Snowflake (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Snowflake connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: defaultHTTPTimeout},
	}
}

func (c *Connector) resolveBaseURL() (string, error) {
	if strings.TrimSpace(c.cfg.BaseURL) != "" {
		u, err := url.Parse(strings.TrimSpace(c.cfg.BaseURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("snowflake invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	host := strings.TrimSpace(c.cfg.Host)
	if host == "" {
		return "", fmt.Errorf("snowflake requires host or spec_url")
	}
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	return strings.TrimRight(host, "/"), nil
}

type statementResp struct {
	ResultSetMetaData struct {
		RowType []struct {
			Name string `json:"name"`
		} `json:"rowType"`
	} `json:"resultSetMetaData"`
	Data    [][]string `json:"data"`
	Message string     `json:"message"`
}

func (c *Connector) queryRows(ctx context.Context, sqlText string) ([]map[string]string, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}

	reqBody := map[string]any{
		"statement": sqlText,
		"timeout":   30,
	}
	if c.cfg.Database != "" {
		reqBody["database"] = c.cfg.Database
	}
	if c.cfg.Warehouse != "" {
		reqBody["warehouse"] = c.cfg.Warehouse
	}
	if c.cfg.Role != "" {
		reqBody["role"] = c.cfg.Role
	}

	rawReq, _ := json.Marshal(reqBody)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v2/statements", bytes.NewReader(rawReq))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to create snowflake request", nil)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if c.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach snowflake endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read snowflake response", nil)
	}
	if len(body) > maxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "snowflake response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, domain.NewError(domain.ErrCredentialError, "snowflake authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("snowflake returned HTTP %d", resp.StatusCode), nil)
	}

	var parsed statementResp
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "invalid snowflake JSON response", nil)
	}

	cols := parsed.ResultSetMetaData.RowType
	out := make([]map[string]string, 0, len(parsed.Data))
	for _, r := range parsed.Data {
		m := make(map[string]string, len(cols))
		for i, col := range cols {
			if i < len(r) {
				m[strings.ToUpper(col.Name)] = r[i]
			}
		}
		out = append(out, m)
	}
	return out, nil
}

// Connect verifies Snowflake SQL REST API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping executes SELECT 1 on Snowflake.
func (c *Connector) Ping(ctx context.Context) error {
	_, err := c.queryRows(ctx, "SELECT 1 AS OK")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Snowflake engine version via CURRENT_VERSION().
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	rows, err := c.queryRows(ctx, "SELECT CURRENT_VERSION() AS VERSION")
	if err != nil {
		return nil, err
	}
	ver := "unknown"
	if len(rows) > 0 && rows[0]["VERSION"] != "" {
		ver = rows[0]["VERSION"]
	}
	return &connectors.Metadata{
		Name:    "snowflake",
		Version: ver,
	}, nil
}

// DiscoverStructures returns tables and views from INFORMATION_SCHEMA.TABLES within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	rows, err := c.queryRows(ctx, `
		SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, COMMENT
		FROM INFORMATION_SCHEMA.TABLES
		WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA')
		ORDER BY TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME
	`)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(rows))
	for _, r := range rows {
		dbName := r["TABLE_CATALOG"]
		schemaName := r["TABLE_SCHEMA"]
		tableName := r["TABLE_NAME"]
		if dbName == "" || schemaName == "" || tableName == "" {
			continue
		}
		if !filter.AllowsObject(dbName, schemaName, tableName) {
			continue
		}
		stType := "table"
		if strings.Contains(strings.ToLower(r["TABLE_TYPE"]), "view") {
			stType = "view"
		}
		var desc *string
		if cm := strings.TrimSpace(r["COMMENT"]); cm != "" {
			desc = &cm
		}
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      schemaName,
			Name:        tableName,
			Type:        stType,
			Description: desc,
		})
	}
	return out, nil
}

// DiscoverFields returns column definitions from INFORMATION_SCHEMA.COLUMNS within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	rows, err := c.queryRows(ctx, `
		SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, IS_NULLABLE, COLUMN_DEFAULT, COMMENT
		FROM INFORMATION_SCHEMA.COLUMNS
		WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA')
		ORDER BY TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION
	`)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0, len(rows))
	for _, r := range rows {
		dbName := r["TABLE_CATALOG"]
		schemaName := r["TABLE_SCHEMA"]
		tableName := r["TABLE_NAME"]
		colName := r["COLUMN_NAME"]
		if dbName == "" || schemaName == "" || tableName == "" || colName == "" {
			continue
		}
		if !filter.AllowsObject(dbName, schemaName, tableName) {
			continue
		}
		var defPtr *string
		if dv := r["COLUMN_DEFAULT"]; dv != "" {
			defPtr = &dv
		}
		var desc *string
		if cm := strings.TrimSpace(r["COMMENT"]); cm != "" {
			desc = &cm
		}
		out = append(out, connectors.Field{
			Database:     dbName,
			Schema:       schemaName,
			Table:        tableName,
			Name:         colName,
			Type:         r["DATA_TYPE"],
			Description:  desc,
			Nullable:     strings.EqualFold(r["IS_NULLABLE"], "YES"),
			DefaultValue: defPtr,
		})
	}
	return out, nil
}

// DiscoverStatistics returns row counts and byte sizes from INFORMATION_SCHEMA.TABLES.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	rows, err := c.queryRows(ctx, `
		SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, COALESCE(ROW_COUNT, 0) AS ROW_COUNT, COALESCE(BYTES, 0) AS BYTES
		FROM INFORMATION_SCHEMA.TABLES
		WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA')
		ORDER BY TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME
	`)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(rows))
	for _, r := range rows {
		dbName := r["TABLE_CATALOG"]
		schemaName := r["TABLE_SCHEMA"]
		tableName := r["TABLE_NAME"]
		if dbName == "" || schemaName == "" || tableName == "" {
			continue
		}
		if !filter.AllowsObject(dbName, schemaName, tableName) {
			continue
		}
		rc, _ := strconv.ParseInt(r["ROW_COUNT"], 10, 64)
		sz, _ := strconv.ParseInt(r["BYTES"], 10, 64)
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   schemaName,
			Table:    tableName,
			RowCount: rc,
			Size:     sz,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
