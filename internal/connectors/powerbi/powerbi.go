package powerbi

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

// Config holds configuration for a read-only Microsoft Power BI REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	GroupID  string // optional workspace/group ID; empty scans /groups + /myorg
	Database string
	Token    string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Microsoft Power BI (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Power BI connector.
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
			return "", fmt.Errorf("powerbi invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	return "https://api.powerbi.com/v1.0/myorg", nil
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) (int, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return 0, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return 0, domain.NewError(domain.ErrQueryError, "failed to create powerbi request", nil)
	}
	if c.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, domain.NewError(domain.ErrConnectivityError, "failed to reach powerbi endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, "failed to read powerbi response", nil)
	}
	if len(body) > maxResponseBytes {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, "powerbi response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return resp.StatusCode, domain.NewError(domain.ErrCredentialError, "powerbi authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, fmt.Sprintf("powerbi returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return resp.StatusCode, domain.NewError(domain.ErrQueryError, "invalid powerbi JSON response", nil)
		}
	}
	return resp.StatusCode, nil
}

// Connect verifies Power BI API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks Power BI /groups or /datasets endpoint.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	_, err := c.doGetJSON(ctx, "/groups?$top=1", &out)
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Power BI connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "powerbi",
		Version: "v1.0",
	}, nil
}

type groupsResp struct {
	Value []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"value"`
}

type datasetsResp struct {
	Value []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"value"`
}

type reportsResp struct {
	Value []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"value"`
}

type tablesResp struct {
	Value []struct {
		Name    string `json:"name"`
		Columns []struct {
			Name     string `json:"name"`
			DataType string `json:"dataType"`
		} `json:"columns"`
	} `json:"value"`
}

func (c *Connector) listWorkspaces(ctx context.Context) ([]struct{ ID, Name string }, error) {
	if strings.TrimSpace(c.cfg.GroupID) != "" {
		name := strings.TrimSpace(c.cfg.Database)
		if name == "" {
			name = strings.TrimSpace(c.cfg.GroupID)
		}
		return []struct{ ID, Name string }{{ID: strings.TrimSpace(c.cfg.GroupID), Name: name}}, nil
	}
	var resp groupsResp
	if _, err := c.doGetJSON(ctx, "/groups", &resp); err != nil {
		return nil, err
	}
	out := make([]struct{ ID, Name string }, 0, len(resp.Value))
	for _, g := range resp.Value {
		if g.ID != "" {
			out = append(out, struct{ ID, Name string }{ID: g.ID, Name: g.Name})
		}
	}
	return out, nil
}

// DiscoverStructures returns Power BI datasets and reports across allowed workspaces.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	workspaces, err := c.listWorkspaces(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0)
	for _, ws := range workspaces {
		if !filter.AllowsDatabase(ws.Name) {
			continue
		}
		var ds datasetsResp
		if _, err := c.doGetJSON(ctx, fmt.Sprintf("/groups/%s/datasets", url.PathEscape(ws.ID)), &ds); err != nil {
			return nil, err
		}
		for _, d := range ds.Value {
			if d.Name != "" && filter.AllowsObject(ws.Name, "datasets", d.Name) {
				out = append(out, connectors.Structure{
					Database: ws.Name,
					Schema:   "datasets",
					Name:     d.Name,
					Type:     "dataset",
				})
			}
		}

		var reps reportsResp
		if _, err := c.doGetJSON(ctx, fmt.Sprintf("/groups/%s/reports", url.PathEscape(ws.ID)), &reps); err == nil {
			for _, r := range reps.Value {
				if r.Name != "" && filter.AllowsObject(ws.Name, "reports", r.Name) {
					out = append(out, connectors.Structure{
						Database: ws.Name,
						Schema:   "reports",
						Name:     r.Name,
						Type:     "report",
					})
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Database != out[j].Database {
			return out[i].Database < out[j].Database
		}
		if out[i].Schema != out[j].Schema {
			return out[i].Schema < out[j].Schema
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// DiscoverFields extracts semantic model tables/columns from Power BI push/model datasets.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	workspaces, err := c.listWorkspaces(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, ws := range workspaces {
		if !filter.AllowsDatabase(ws.Name) {
			continue
		}
		var ds datasetsResp
		if _, err := c.doGetJSON(ctx, fmt.Sprintf("/groups/%s/datasets", url.PathEscape(ws.ID)), &ds); err != nil {
			return nil, err
		}
		for _, d := range ds.Value {
			if d.Name == "" || !filter.AllowsObject(ws.Name, "datasets", d.Name) {
				continue
			}
			var tbls tablesResp
			path := fmt.Sprintf("/groups/%s/datasets/%s/tables", url.PathEscape(ws.ID), url.PathEscape(d.ID))
			if status, err := c.doGetJSON(ctx, path, &tbls); err != nil {
				if status == http.StatusNotFound || status == http.StatusBadRequest {
					continue
				}
				return nil, err
			}
			for _, tbl := range tbls.Value {
				for _, col := range tbl.Columns {
					out = append(out, connectors.Field{
						Database: ws.Name,
						Schema:   "datasets",
						Table:    d.Name,
						Name:     tbl.Name + "." + col.Name,
						Type:     col.DataType,
						Nullable: true,
					})
				}
			}
		}
	}
	return out, nil
}

// DiscoverStatistics returns dataset table counts per allowed Power BI dataset.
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
