package pyroscope

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Grafana Pyroscope connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
	TenantID string
}

// Connector implements connectors.Connector for Grafana Pyroscope (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Pyroscope connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 4040, "pyroscope")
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
	return "pyroscope"
}

// Connect verifies Pyroscope readiness.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Pyroscope /ready.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/ready", c.cfg.Auth, c.headers(), "pyroscope")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Pyroscope metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{Name: "pyroscope", Version: "pyroscope-api"}, nil
}

// DiscoverStructures returns profiled applications from /pyroscope/api/v1/label/values?name=service_name (fallback /api/apps).
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var apps []string
	var lv struct {
		Names []string `json:"names"`
		Data  []string `json:"data"`
	}
	if err := c.client.GetJSON(ctx, base, "/pyroscope/api/v1/label/values?name=service_name", c.cfg.Auth, c.headers(), "pyroscope", &lv); err == nil {
		apps = append(apps, lv.Names...)
		apps = append(apps, lv.Data...)
	}
	if len(apps) == 0 {
		var apiApps []struct {
			Name string `json:"name"`
		}
		if err := c.client.GetJSON(ctx, base, "/api/apps", c.cfg.Auth, c.headers(), "pyroscope", &apiApps); err == nil {
			for _, a := range apiApps {
				if a.Name != "" {
					apps = append(apps, a.Name)
				}
			}
		}
	}
	sort.Strings(apps)
	var out []connectors.Structure
	for _, app := range apps {
		if sf.AllowsObject(db, "profiles", app) {
			out = append(out, connectors.Structure{Database: db, Schema: "profiles", Name: app, Type: "profile_app"})
		}
	}
	return out, nil
}

// DiscoverFields returns standard continuous profiling fields per profiled app.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	std := []struct{ name, typ string }{
		{"cpu_samples", "int64"},
		{"alloc_space_bytes", "int64"},
		{"inuse_objects", "int64"},
		{"goroutines", "int64"},
	}
	var out []connectors.Field
	for _, s := range structs {
		for _, f := range std {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: f.name, Type: f.typ, Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns statistics for discovered profiled apps.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, s := range structs {
		out = append(out, connectors.Statistic{Database: s.Database, Schema: s.Schema, Table: s.Name})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Pyroscope OSS does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
