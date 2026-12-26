package trino

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
	maxFollowPages     = 100
)

// Config holds configuration for a read-only Trino / Presto HTTP connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Catalog  string
	User     string
	Password string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Trino / Presto via /v1/statement (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Trino/Presto connector.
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
			return "", fmt.Errorf("trino invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("trino requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 8080
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedCatalog() string {
	if strings.TrimSpace(c.cfg.Catalog) != "" {
		return strings.TrimSpace(c.cfg.Catalog)
	}
	return "tpch"
}

func (c *Connector) trinoUser() string {
	if strings.TrimSpace(c.cfg.User) != "" {
		return strings.TrimSpace(c.cfg.User)
	}
	return "rl_probe"
}

type statementResp struct {
	NextURI string          `json:"nextUri"`
	Columns []struct {
		Name string `json:"name"`
	} `json:"columns"`
	Data  [][]any `json:"data"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

func (c *Connector) doStatementRequest(ctx context.Context, method, targetURL string, body string) (*statementResp, error) {
	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to create trino request", nil)
	}
	req.Header.Set("X-Trino-User", c.trinoUser())
	req.Header.Set("X-Presto-User", c.trinoUser())
	if cat := c.normalizedCatalog(); cat != "" {
		req.Header.Set("X-Trino-Catalog", cat)
		req.Header.Set("X-Presto-Catalog", cat)
	}
	if c.cfg.Password != "" && c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach trino endpoint", nil)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read trino response", nil)
	}
	if len(raw) > maxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "trino response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, domain.NewError(domain.ErrCredentialError, "trino authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("trino returned HTTP %d", resp.StatusCode), nil)
	}

	var parsed statementResp
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "invalid trino JSON response", nil)
	}
	if parsed.Error != nil {
		return nil, domain.NewError(domain.ErrQueryError, "trino query failed", nil)
	}
	return &parsed, nil
}

func (c *Connector) queryRows(ctx context.Context, sqlQuery string) ([]map[string]any, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}

	st, err := c.doStatementRequest(ctx, http.MethodPost, base+"/v1/statement", sqlQuery)
	if err != nil {
		return nil, err
	}

	var cols []string
	var rows []map[string]any
	appendPage := func(page *statementResp) {
		if len(cols) == 0 && len(page.Columns) > 0 {
			cols = make([]string, len(page.Columns))
			for i, col := range page.Columns {
				cols[i] = col.Name
			}
		}
		for _, r := range page.Data {
			m := make(map[string]any, len(cols))
			for i, cName := range cols {
				if i < len(r) {
					m[cName] = r[i]
				}
			}
			rows = append(rows, m)
		}
	}

	appendPage(st)
	for pages := 0; st.NextURI != "" && pages < maxFollowPages; pages++ {
		st, err = c.doStatementRequest(ctx, http.MethodGet, st.NextURI, "")
		if err != nil {
			return nil, err
		}
		appendPage(st)
	}
	return rows, nil
}

// Connect verifies Trino connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks Trino /v1/info endpoint.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/info", nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create trino info request", nil)
	}
	if c.cfg.Password != "" && c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach trino endpoint", nil)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 65536))
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "trino authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("trino returned HTTP %d", resp.StatusCode), nil)
	}
	return nil
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Trino version from /v1/info.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/info", nil)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to create trino info request", nil)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach trino endpoint", nil)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read trino info", nil)
	}
	var info struct {
		NodeVersion struct {
			Version string `json:"version"`
		} `json:"nodeVersion"`
	}
	_ = json.Unmarshal(raw, &info)
	ver := info.NodeVersion.Version
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "trino",
		Version: ver,
	}, nil
}

// DiscoverStructures returns tables and views from information_schema.tables within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	rows, err := c.queryRows(ctx, `
		SELECT table_catalog, table_schema, table_name, table_type
		FROM information_schema.tables
		WHERE table_schema NOT IN ('information_schema')
		ORDER BY table_catalog, table_schema, table_name
	`)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(rows))
	for _, r := range rows {
		catName := asString(r["table_catalog"])
		schemaName := asString(r["table_schema"])
		tableName := asString(r["table_name"])
		tType := strings.ToLower(asString(r["table_type"]))
		if catName == "" || schemaName == "" || tableName == "" {
			continue
		}
		if !filter.AllowsObject(catName, schemaName, tableName) {
			continue
		}
		stType := "table"
		if strings.Contains(tType, "view") {
			stType = "view"
		}
		out = append(out, connectors.Structure{
			Database: catName,
			Schema:   schemaName,
			Name:     tableName,
			Type:     stType,
		})
	}
	return out, nil
}

// DiscoverFields returns columns from information_schema.columns within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	rows, err := c.queryRows(ctx, `
		SELECT table_catalog, table_schema, table_name, column_name, data_type, is_nullable, column_default, comment
		FROM information_schema.columns
		WHERE table_schema NOT IN ('information_schema')
		ORDER BY table_catalog, table_schema, table_name, ordinal_position
	`)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0, len(rows))
	for _, r := range rows {
		catName := asString(r["table_catalog"])
		schemaName := asString(r["table_schema"])
		tableName := asString(r["table_name"])
		colName := asString(r["column_name"])
		colType := asString(r["data_type"])
		if catName == "" || schemaName == "" || tableName == "" || colName == "" {
			continue
		}
		if !filter.AllowsObject(catName, schemaName, tableName) {
			continue
		}
		var defVal *string
		if dv := asString(r["column_default"]); dv != "" {
			defVal = &dv
		}
		var desc *string
		if cm := asString(r["comment"]); cm != "" {
			desc = &cm
		}
		out = append(out, connectors.Field{
			Database:     catName,
			Schema:       schemaName,
			Table:        tableName,
			Name:         colName,
			Type:         colType,
			Description:  desc,
			Nullable:     strings.EqualFold(asString(r["is_nullable"]), "YES"),
			DefaultValue: defVal,
		})
	}
	return out, nil
}

// DiscoverStatistics returns table entries with zeroed stats when engine-level counts are unavailable.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, st := range structs {
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

func asString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}
