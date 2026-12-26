package grafana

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

// Config holds configuration for a read-only Grafana REST API connector.
type Config struct {
	TargetID   string
	BaseURL    string
	Host       string
	Port       int
	Database   string
	User       string
	Password   string `json:"-" yaml:"-"`
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Grafana (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Grafana connector.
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
			return "", fmt.Errorf("grafana invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("grafana requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 3000
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "grafana"
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create grafana request", nil)
	}
	if c.cfg.Token != "" {
		hdr := strings.TrimSpace(c.cfg.AuthHeader)
		if hdr == "" {
			req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
		} else {
			req.Header.Set(hdr, c.cfg.Token)
		}
	} else if c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach grafana endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read grafana response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "grafana response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "grafana authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("grafana returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid grafana JSON response", nil)
		}
	}
	return nil
}

// Connect verifies Grafana API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks Grafana /api/health.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doGetJSON(ctx, "/api/health", &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Grafana version from /api/health.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var health struct {
		Version string `json:"version"`
	}
	if err := c.doGetJSON(ctx, "/api/health", &health); err != nil {
		return nil, err
	}
	ver := health.Version
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "grafana",
		Version: ver,
	}, nil
}

type dsItem struct {
	Name      string `json:"name"`
	Type      string `json:"type"`
	Access    string `json:"access"`
	IsDefault bool   `json:"isDefault"`
}

type searchDashItem struct {
	UID   string `json:"uid"`
	Title string `json:"title"`
}

type dashDetailResp struct {
	Dashboard struct {
		Title  string `json:"title"`
		Panels []struct {
			Title string `json:"title"`
			Type  string `json:"type"`
		} `json:"panels"`
	} `json:"dashboard"`
}

// DiscoverStructures returns Grafana datasources and dashboards within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	var datasources []dsItem
	if err := c.doGetJSON(ctx, "/api/datasources", &datasources); err != nil {
		return nil, err
	}
	var dashboards []searchDashItem
	if err := c.doGetJSON(ctx, "/api/search?type=dash-db&limit=200", &dashboards); err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(datasources)+len(dashboards))
	for _, ds := range datasources {
		if ds.Name == "" || !filter.AllowsObject(dbName, "datasources", ds.Name) {
			continue
		}
		desc := ds.Type
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      "datasources",
			Name:        ds.Name,
			Type:        "datasource",
			Description: &desc,
		})
	}
	for _, dash := range dashboards {
		if dash.Title == "" || !filter.AllowsObject(dbName, "dashboards", dash.Title) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "dashboards",
			Name:     dash.Title,
			Type:     "dashboard",
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Schema != out[j].Schema {
			return out[i].Schema < out[j].Schema
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// DiscoverFields extracts dashboard panels and safe datasource attributes within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	var dashboards []searchDashItem
	if err := c.doGetJSON(ctx, "/api/search?type=dash-db&limit=200", &dashboards); err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, dash := range dashboards {
		if dash.Title == "" || dash.UID == "" || !filter.AllowsObject(dbName, "dashboards", dash.Title) {
			continue
		}
		var detail dashDetailResp
		if err := c.doGetJSON(ctx, "/api/dashboards/uid/"+url.PathEscape(dash.UID), &detail); err != nil {
			return nil, err
		}
		for _, p := range detail.Dashboard.Panels {
			if p.Title == "" {
				continue
			}
			pt := p.Type
			if pt == "" {
				pt = "panel"
			}
			out = append(out, connectors.Field{
				Database: dbName,
				Schema:   "dashboards",
				Table:    dash.Title,
				Name:     p.Title,
				Type:     pt,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns panel counts per allowed Grafana dashboard.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	var dashboards []searchDashItem
	if err := c.doGetJSON(ctx, "/api/search?type=dash-db&limit=200", &dashboards); err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(dashboards))
	for _, dash := range dashboards {
		if dash.Title == "" || dash.UID == "" || !filter.AllowsObject(dbName, "dashboards", dash.Title) {
			continue
		}
		var detail dashDetailResp
		if err := c.doGetJSON(ctx, "/api/dashboards/uid/"+url.PathEscape(dash.UID), &detail); err != nil {
			return nil, err
		}
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   "dashboards",
			Table:    dash.Title,
			RowCount: int64(len(detail.Dashboard.Panels)),
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
