package databricks

import (
	"context"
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

// Config holds configuration for a read-only Databricks Unity Catalog REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Catalog  string
	Token    string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Databricks Unity Catalog (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Databricks Unity Catalog connector.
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
			return "", fmt.Errorf("databricks invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	host := strings.TrimSpace(c.cfg.Host)
	if host == "" {
		return "", fmt.Errorf("databricks requires host or spec_url")
	}
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	return strings.TrimRight(host, "/"), nil
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create databricks request", nil)
	}
	if c.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach databricks endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read databricks response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "databricks response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "databricks authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("databricks returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid databricks JSON response", nil)
		}
	}
	return nil
}

// Connect verifies Databricks Unity Catalog connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks Unity Catalog /api/2.1/unity-catalog/catalogs.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doGetJSON(ctx, "/api/2.1/unity-catalog/catalogs?max_results=1", &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Databricks Unity Catalog metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "databricks",
		Version: "unity-catalog-2.1",
	}, nil
}

type catalogsResp struct {
	Catalogs []struct {
		Name string `json:"name"`
	} `json:"catalogs"`
}

type schemasResp struct {
	Schemas []struct {
		Name string `json:"name"`
	} `json:"schemas"`
}

type tablesResp struct {
	Tables []struct {
		CatalogName string `json:"catalog_name"`
		SchemaName  string `json:"schema_name"`
		Name        string `json:"name"`
		TableType   string `json:"table_type"`
		Comment     string `json:"comment"`
		Columns     []struct {
			Name     string `json:"name"`
			TypeText string `json:"type_text"`
			Nullable bool   `json:"nullable"`
			Comment  string `json:"comment"`
		} `json:"columns"`
	} `json:"tables"`
}

func (c *Connector) listCatalogs(ctx context.Context) ([]string, error) {
	if strings.TrimSpace(c.cfg.Catalog) != "" {
		return []string{strings.TrimSpace(c.cfg.Catalog)}, nil
	}
	var resp catalogsResp
	if err := c.doGetJSON(ctx, "/api/2.1/unity-catalog/catalogs", &resp); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(resp.Catalogs))
	for _, cat := range resp.Catalogs {
		if cat.Name != "" && cat.Name != "system" {
			out = append(out, cat.Name)
		}
	}
	sort.Strings(out)
	return out, nil
}

func (c *Connector) collectTables(ctx context.Context, filter connectors.ScopeFilter) (tablesResp, error) {
	var all tablesResp
	catalogs, err := c.listCatalogs(ctx)
	if err != nil {
		return all, err
	}
	for _, cat := range catalogs {
		if !filter.AllowsDatabase(cat) {
			continue
		}
		var sResp schemasResp
		if err := c.doGetJSON(ctx, "/api/2.1/unity-catalog/schemas?catalog_name="+url.QueryEscape(cat), &sResp); err != nil {
			return all, err
		}
		for _, sch := range sResp.Schemas {
			if sch.Name == "" || sch.Name == "information_schema" {
				continue
			}
			var tResp tablesResp
			path := fmt.Sprintf("/api/2.1/unity-catalog/tables?catalog_name=%s&schema_name=%s",
				url.QueryEscape(cat), url.QueryEscape(sch.Name))
			if err := c.doGetJSON(ctx, path, &tResp); err != nil {
				return all, err
			}
			for _, tbl := range tResp.Tables {
				if filter.AllowsObject(cat, sch.Name, tbl.Name) {
					all.Tables = append(all.Tables, tbl)
				}
			}
		}
	}
	return all, nil
}

// DiscoverStructures returns Unity Catalog tables and views within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	collected, err := c.collectTables(ctx, filter)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(collected.Tables))
	for _, tbl := range collected.Tables {
		stType := "table"
		if strings.Contains(strings.ToUpper(tbl.TableType), "VIEW") {
			stType = "view"
		}
		var desc *string
		if cm := strings.TrimSpace(tbl.Comment); cm != "" {
			desc = &cm
		}
		out = append(out, connectors.Structure{
			Database:    tbl.CatalogName,
			Schema:      tbl.SchemaName,
			Name:        tbl.Name,
			Type:        stType,
			Description: desc,
		})
	}
	return out, nil
}

// DiscoverFields extracts column definitions from Unity Catalog table metadata.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	collected, err := c.collectTables(ctx, filter)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, tbl := range collected.Tables {
		for _, col := range tbl.Columns {
			var desc *string
			if cm := strings.TrimSpace(col.Comment); cm != "" {
				desc = &cm
			}
			out = append(out, connectors.Field{
				Database:    tbl.CatalogName,
				Schema:      tbl.SchemaName,
				Table:       tbl.Name,
				Name:        col.Name,
				Type:        col.TypeText,
				Description: desc,
				Nullable:    col.Nullable,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns column-count metadata per Unity Catalog table.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	collected, err := c.collectTables(ctx, filter)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(collected.Tables))
	for _, tbl := range collected.Tables {
		out = append(out, connectors.Statistic{
			Database: tbl.CatalogName,
			Schema:   tbl.SchemaName,
			Table:    tbl.Name,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
