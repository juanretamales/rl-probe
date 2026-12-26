package cataloghttp

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config configures a read-only HTTP metadata gateway connector for enterprise/cloud engines.
type Config struct {
	TargetID    string
	EngineName  string
	DefaultPort int
	BaseURL     string
	Host        string
	Port        int
	Database    string
	Auth        restutil.AuthConfig
}

// Connector implements connectors.Connector via a standardized read-only HTTP metadata gateway.
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only HTTP catalog gateway connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) engine() string {
	if strings.TrimSpace(c.cfg.EngineName) != "" {
		return strings.TrimSpace(c.cfg.EngineName)
	}
	return "cataloghttp"
}

func (c *Connector) baseURL() (string, error) {
	p := c.cfg.DefaultPort
	if p <= 0 {
		p = 8080
	}
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, p, c.engine())
}

// Connect verifies gateway health.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks /health.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/health", c.cfg.Auth, nil, c.engine())
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns engine metadata from /v1/metadata (fallback ping).
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var meta connectors.Metadata
	if err := c.client.GetJSON(ctx, base, "/v1/metadata", c.cfg.Auth, nil, c.engine(), &meta); err != nil {
		if err2 := c.Ping(ctx); err2 != nil {
			return nil, err2
		}
		return &connectors.Metadata{Name: c.engine(), Version: "http-gateway"}, nil
	}
	if meta.Name == "" {
		meta.Name = c.engine()
	}
	if meta.Version == "" {
		meta.Version = "http-gateway"
	}
	return &meta, nil
}

// DiscoverStructures returns structures from /v1/structures filtered by effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var items []connectors.Structure
	if err := c.client.GetJSON(ctx, base, "/v1/structures", c.cfg.Auth, nil, c.engine(), &items); err != nil {
		return nil, err
	}
	var out []connectors.Structure
	for _, it := range items {
		if sf.AllowsObject(it.Database, it.Schema, it.Name) {
			out = append(out, it)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns fields from /v1/fields filtered by effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var items []connectors.Field
	if err := c.client.GetJSON(ctx, base, "/v1/fields", c.cfg.Auth, nil, c.engine(), &items); err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, f := range items {
		if sf.AllowsObject(f.Database, f.Schema, f.Table) {
			out = append(out, f)
		}
	}
	return out, nil
}

// DiscoverStatistics returns statistics from /v1/statistics filtered by effectiveScope.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var items []connectors.Statistic
	if err := c.client.GetJSON(ctx, base, "/v1/statistics", c.cfg.Auth, nil, c.engine(), &items); err != nil {
		return nil, err
	}
	var out []connectors.Statistic
	for _, st := range items {
		if sf.AllowsObject(st.Database, st.Schema, st.Table) {
			out = append(out, st)
		}
	}
	return out, nil
}

// DiscoverUsers returns users from /v1/users (or empty slice if unsupported).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.HasUsers && len(sf.Users) == 0 {
		return []connectors.User{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var items []connectors.User
	if err := c.client.GetJSON(ctx, base, "/v1/users", c.cfg.Auth, nil, c.engine(), &items); err != nil {
		return []connectors.User{}, nil
	}
	var out []connectors.User
	for _, u := range items {
		if sf.AllowsUser(u.Username) {
			out = append(out, u)
		}
	}
	return out, nil
}
