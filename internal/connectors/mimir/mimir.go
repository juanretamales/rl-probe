package mimir

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Grafana Mimir connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
	TenantID string
}

// Connector implements connectors.Connector for Grafana Mimir (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Mimir connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8080, "mimir")
}

func (c *Connector) headers() map[string]string {
	if strings.TrimSpace(c.cfg.TenantID) != "" {
		return map[string]string{"X-Scope-OrgID": strings.TrimSpace(c.cfg.TenantID)}
	}
	return nil
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "mimir"
}

// Connect verifies Mimir readiness.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Mimir /prometheus/api/v1/labels (fallback /api/v1/labels).
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	if _, err := c.client.Get(ctx, base, "/prometheus/api/v1/labels", c.cfg.Auth, c.headers(), "mimir"); err == nil {
		return nil
	}
	_, err = c.client.Get(ctx, base, "/api/v1/labels", c.cfg.Auth, c.headers(), "mimir")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Mimir build info.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var bi struct {
		Data struct {
			Version string `json:"version"`
		} `json:"data"`
	}
	if err := c.client.GetJSON(ctx, base, "/prometheus/api/v1/status/buildinfo", c.cfg.Auth, c.headers(), "mimir", &bi); err != nil {
		if err2 := c.Ping(ctx); err2 != nil {
			return nil, err2
		}
		return &connectors.Metadata{Name: "mimir", Version: "mimir-api"}, nil
	}
	ver := strings.TrimSpace(bi.Data.Version)
	if ver == "" {
		ver = "mimir-api"
	}
	return &connectors.Metadata{Name: "mimir", Version: ver}, nil
}

func (c *Connector) getStringList(ctx context.Context, primaryPath, fallbackPath string) ([]string, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Data []string `json:"data"`
	}
	if err := c.client.GetJSON(ctx, base, primaryPath, c.cfg.Auth, c.headers(), "mimir", &resp); err != nil {
		if err2 := c.client.GetJSON(ctx, base, fallbackPath, c.cfg.Auth, c.headers(), "mimir", &resp); err2 != nil {
			return nil, err2
		}
	}
	sort.Strings(resp.Data)
	return resp.Data, nil
}

// DiscoverStructures returns Mimir metric names.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	metrics, err := c.getStringList(ctx, "/prometheus/api/v1/label/__name__/values", "/api/v1/label/__name__/values")
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, m := range metrics {
		if sf.AllowsObject(db, "metrics", m) {
			out = append(out, connectors.Structure{Database: db, Schema: "metrics", Name: m, Type: "metric"})
		}
	}
	return out, nil
}

// DiscoverFields returns Mimir label names as fields on each discovered metric.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	labels, err := c.getStringList(ctx, "/prometheus/api/v1/labels", "/api/v1/labels")
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		for _, l := range labels {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: l, Type: "string", Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns metric label cardinality statistics.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	labels, err := c.getStringList(ctx, "/prometheus/api/v1/labels", "/api/v1/labels")
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, s := range structs {
		out = append(out, connectors.Statistic{
			Database: s.Database, Schema: s.Schema, Table: s.Name,
			RowCount: int64(len(labels)),
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Mimir does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
