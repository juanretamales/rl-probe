package superset

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
)

// Config holds configuration for a read-only Apache Superset REST API connector.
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

// Connector implements connectors.Connector for Apache Superset BI (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client

	mu          sync.RWMutex
	accessToken string
}

// NewConnector creates a new read-only Apache Superset connector.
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
			return "", fmt.Errorf("superset invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("superset requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 8088
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "superset"
}

func (c *Connector) ensureAccessToken(ctx context.Context) error {
	if c.cfg.Token != "" || c.cfg.User == "" || c.cfg.Password == "" {
		return nil
	}
	c.mu.RLock()
	has := c.accessToken != ""
	c.mu.RUnlock()
	if has {
		return nil
	}

	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	payload, _ := json.Marshal(map[string]any{
		"username": c.cfg.User,
		"password": c.cfg.Password,
		"provider": "db",
		"refresh":  true,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v1/security/login", bytes.NewReader(payload))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create superset login request", nil)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach superset endpoint", nil)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "superset authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("superset login returned HTTP %d", resp.StatusCode), nil)
	}
	var res struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(body, &res); err != nil || res.AccessToken == "" {
		return domain.NewError(domain.ErrCredentialError, "superset access_token missing", nil)
	}
	c.mu.Lock()
	c.accessToken = res.AccessToken
	c.mu.Unlock()
	return nil
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	if err := c.ensureAccessToken(ctx); err != nil {
		return err
	}
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create superset request", nil)
	}
	token := c.cfg.Token
	if token == "" {
		c.mu.RLock()
		token = c.accessToken
		c.mu.RUnlock()
	}
	if token != "" {
		hdr := strings.TrimSpace(c.cfg.AuthHeader)
		if hdr == "" {
			req.Header.Set("Authorization", "Bearer "+token)
		} else {
			req.Header.Set(hdr, token)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach superset endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read superset response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "superset response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "superset authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("superset returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid superset JSON response", nil)
		}
	}
	return nil
}

// Connect verifies Superset connectivity and authentication.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies Superset API availability.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doGetJSON(ctx, "/api/v1/dataset/?q=(page_size:1)", &out)
}

// Close clears cached token and closes idle HTTP connections.
func (c *Connector) Close() error {
	c.mu.Lock()
	c.accessToken = ""
	c.mu.Unlock()
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Apache Superset connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "superset",
		Version: "v1",
	}, nil
}

type datasetsResp struct {
	Result []struct {
		ID          int    `json:"id"`
		TableName   string `json:"table_name"`
		Description string `json:"description"`
	} `json:"result"`
}

type dashboardsResp struct {
	Result []struct {
		ID             int    `json:"id"`
		DashboardTitle string `json:"dashboard_title"`
	} `json:"result"`
}

type chartsResp struct {
	Result []struct {
		ID          int    `json:"id"`
		SliceName   string `json:"slice_name"`
		VizType     string `json:"viz_type"`
		Description string `json:"description"`
	} `json:"result"`
}

type datasetDetailResp struct {
	Result struct {
		ID        int    `json:"id"`
		TableName string `json:"table_name"`
		Columns   []struct {
			ColumnName  string `json:"column_name"`
			Type        string `json:"type"`
			Description string `json:"description"`
		} `json:"columns"`
	} `json:"result"`
}

// DiscoverStructures returns datasets, dashboards, and charts within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	var ds datasetsResp
	if err := c.doGetJSON(ctx, "/api/v1/dataset/?q=(page_size:200)", &ds); err != nil {
		return nil, err
	}
	var dash dashboardsResp
	if err := c.doGetJSON(ctx, "/api/v1/dashboard/?q=(page_size:200)", &dash); err != nil {
		return nil, err
	}
	var charts chartsResp
	if err := c.doGetJSON(ctx, "/api/v1/chart/?q=(page_size:200)", &charts); err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(ds.Result)+len(dash.Result)+len(charts.Result))
	for _, d := range ds.Result {
		if d.TableName == "" || !filter.AllowsObject(dbName, "datasets", d.TableName) {
			continue
		}
		var desc *string
		if s := strings.TrimSpace(d.Description); s != "" {
			desc = &s
		}
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      "datasets",
			Name:        d.TableName,
			Type:        "dataset",
			Description: desc,
		})
	}
	for _, db := range dash.Result {
		if db.DashboardTitle == "" || !filter.AllowsObject(dbName, "dashboards", db.DashboardTitle) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "dashboards",
			Name:     db.DashboardTitle,
			Type:     "dashboard",
		})
	}
	for _, ch := range charts.Result {
		if ch.SliceName == "" || !filter.AllowsObject(dbName, "charts", ch.SliceName) {
			continue
		}
		var desc *string
		if s := strings.TrimSpace(ch.Description); s != "" {
			desc = &s
		}
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      "charts",
			Name:        ch.SliceName,
			Type:        "chart",
			Description: desc,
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

// DiscoverFields returns column definitions for allowed Superset datasets.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	var ds datasetsResp
	if err := c.doGetJSON(ctx, "/api/v1/dataset/?q=(page_size:200)", &ds); err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, d := range ds.Result {
		if d.TableName == "" || !filter.AllowsObject(dbName, "datasets", d.TableName) {
			continue
		}
		var detail datasetDetailResp
		if err := c.doGetJSON(ctx, fmt.Sprintf("/api/v1/dataset/%d", d.ID), &detail); err != nil {
			return nil, err
		}
		for _, col := range detail.Result.Columns {
			if col.ColumnName == "" {
				continue
			}
			typ := col.Type
			if typ == "" {
				typ = "unknown"
			}
			var desc *string
			if s := strings.TrimSpace(col.Description); s != "" {
				desc = &s
			}
			out = append(out, connectors.Field{
				Database:    dbName,
				Schema:      "datasets",
				Table:       d.TableName,
				Name:        col.ColumnName,
				Type:        typ,
				Description: desc,
				Nullable:    true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns column counts per allowed Superset dataset.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	var ds datasetsResp
	if err := c.doGetJSON(ctx, "/api/v1/dataset/?q=(page_size:200)", &ds); err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(ds.Result))
	for _, d := range ds.Result {
		if d.TableName == "" || !filter.AllowsObject(dbName, "datasets", d.TableName) {
			continue
		}
		var detail datasetDetailResp
		if err := c.doGetJSON(ctx, fmt.Sprintf("/api/v1/dataset/%d", d.ID), &detail); err != nil {
			return nil, err
		}
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   "datasets",
			Table:    d.TableName,
			RowCount: int64(len(detail.Result.Columns)),
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
