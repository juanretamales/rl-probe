package tableau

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
	apiVersion         = "3.22"
)

// Config holds configuration for a read-only Tableau Server / Cloud REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	SiteID   string
	Database string
	Token    string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Tableau REST API (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Tableau connector.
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
			return "", fmt.Errorf("tableau invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	host := strings.TrimSpace(c.cfg.Host)
	if host == "" {
		return "", fmt.Errorf("tableau requires host or spec_url")
	}
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	return strings.TrimRight(host, "/"), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	if strings.TrimSpace(c.cfg.SiteID) != "" {
		return strings.TrimSpace(c.cfg.SiteID)
	}
	return "default"
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create tableau request", nil)
	}
	req.Header.Set("Accept", "application/json")
	if c.cfg.Token != "" {
		req.Header.Set("X-Tableau-Auth", c.cfg.Token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach tableau endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read tableau response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "tableau response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "tableau authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("tableau returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid tableau JSON response", nil)
		}
	}
	return nil
}

// Connect verifies Tableau REST API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks /api/3.22/serverinfo.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doGetJSON(ctx, "/api/"+apiVersion+"/serverinfo", &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Tableau Server version from serverinfo.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var resp struct {
		ServerInfo struct {
			ProductVersion struct {
				Value string `json:"value"`
			} `json:"productVersion"`
		} `json:"serverInfo"`
	}
	if err := c.doGetJSON(ctx, "/api/"+apiVersion+"/serverinfo", &resp); err != nil {
		return nil, err
	}
	ver := resp.ServerInfo.ProductVersion.Value
	if ver == "" {
		ver = apiVersion
	}
	return &connectors.Metadata{
		Name:    "tableau",
		Version: ver,
	}, nil
}

type workbooksResp struct {
	Workbooks struct {
		Workbook []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"workbook"`
	} `json:"workbooks"`
}

type datasourcesResp struct {
	Datasources struct {
		Datasource []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
			Type string `json:"type"`
		} `json:"datasource"`
	} `json:"datasources"`
}

type viewsResp struct {
	Views struct {
		View []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"view"`
	} `json:"views"`
}

// DiscoverStructures returns Tableau workbooks and published datasources within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	if strings.TrimSpace(c.cfg.SiteID) == "" {
		return nil, domain.NewError(domain.ErrConfigurationError, "tableau requires site_id (service_name)", nil)
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	var wb workbooksResp
	if err := c.doGetJSON(ctx, fmt.Sprintf("/api/%s/sites/%s/workbooks", apiVersion, url.PathEscape(c.cfg.SiteID)), &wb); err != nil {
		return nil, err
	}
	var ds datasourcesResp
	if err := c.doGetJSON(ctx, fmt.Sprintf("/api/%s/sites/%s/datasources", apiVersion, url.PathEscape(c.cfg.SiteID)), &ds); err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(wb.Workbooks.Workbook)+len(ds.Datasources.Datasource))
	for _, w := range wb.Workbooks.Workbook {
		if w.Name != "" && filter.AllowsObject(dbName, "workbooks", w.Name) {
			out = append(out, connectors.Structure{
				Database: dbName,
				Schema:   "workbooks",
				Name:     w.Name,
				Type:     "workbook",
			})
		}
	}
	for _, d := range ds.Datasources.Datasource {
		if d.Name != "" && filter.AllowsObject(dbName, "datasources", d.Name) {
			var desc *string
			if d.Type != "" {
				t := d.Type
				desc = &t
			}
			out = append(out, connectors.Structure{
				Database:    dbName,
				Schema:      "datasources",
				Name:        d.Name,
				Type:        "datasource",
				Description: desc,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Schema != out[j].Schema {
			return out[i].Schema < out[j].Schema
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// DiscoverFields returns views inside allowed Tableau workbooks.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	if strings.TrimSpace(c.cfg.SiteID) == "" {
		return nil, domain.NewError(domain.ErrConfigurationError, "tableau requires site_id (service_name)", nil)
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	var wb workbooksResp
	if err := c.doGetJSON(ctx, fmt.Sprintf("/api/%s/sites/%s/workbooks", apiVersion, url.PathEscape(c.cfg.SiteID)), &wb); err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, w := range wb.Workbooks.Workbook {
		if w.Name == "" || !filter.AllowsObject(dbName, "workbooks", w.Name) {
			continue
		}
		var vr viewsResp
		path := fmt.Sprintf("/api/%s/sites/%s/workbooks/%s/views",
			apiVersion, url.PathEscape(c.cfg.SiteID), url.PathEscape(w.ID))
		if err := c.doGetJSON(ctx, path, &vr); err != nil {
			return nil, err
		}
		for _, v := range vr.Views.View {
			out = append(out, connectors.Field{
				Database: dbName,
				Schema:   "workbooks",
				Table:    w.Name,
				Name:     v.Name,
				Type:     "view",
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns view counts per allowed Tableau workbook.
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
