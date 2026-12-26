package redash

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Redash REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Redash (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Redash connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 5000, "redash")
}

func (c *Connector) authConfig() restutil.AuthConfig {
	auth := c.cfg.Auth
	if auth.Token != "" && strings.TrimSpace(auth.AuthHeader) == "" {
		auth.AuthHeader = "Authorization"
		if !strings.HasPrefix(auth.Token, "Key ") && !strings.HasPrefix(auth.Token, "Bearer ") {
			auth.Token = "Key " + auth.Token
		}
	}
	return auth
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "redash"
}

// Connect verifies Redash API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Redash /api/dashboards.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/api/dashboards", c.authConfig(), nil, "redash")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Redash version from /api/session (fallback ping).
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var sess struct {
		ClientConfig struct {
			Version string `json:"version"`
		} `json:"client_config"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/session", c.authConfig(), nil, "redash", &sess); err != nil {
		if err2 := c.Ping(ctx); err2 != nil {
			return nil, err2
		}
		return &connectors.Metadata{Name: "redash", Version: "redash-api"}, nil
	}
	ver := strings.TrimSpace(sess.ClientConfig.Version)
	if ver == "" {
		ver = "redash-api"
	}
	return &connectors.Metadata{Name: "redash", Version: ver}, nil
}

// DiscoverStructures returns Redash dashboards and queries.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var dashResp struct {
		Results []struct {
			Name string `json:"name"`
			Slug string `json:"slug"`
		} `json:"results"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/dashboards", c.authConfig(), nil, "redash", &dashResp); err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, d := range dashResp.Results {
		name := d.Name
		if name == "" {
			name = d.Slug
		}
		if name != "" && sf.AllowsObject(db, "dashboards", name) {
			out = append(out, connectors.Structure{Database: db, Schema: "dashboards", Name: name, Type: "dashboard"})
		}
	}
	var queryResp struct {
		Results []struct {
			Name string `json:"name"`
		} `json:"results"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/queries", c.authConfig(), nil, "redash", &queryResp); err == nil {
		for _, q := range queryResp.Results {
			if q.Name != "" && sf.AllowsObject(db, "queries", q.Name) {
				out = append(out, connectors.Structure{Database: db, Schema: "queries", Name: q.Name, Type: "query"})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns standard BI fields per Redash dashboard/query.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		out = append(out,
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "id", Type: "int64", IsPK: true},
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "name", Type: "string", Nullable: false},
		)
	}
	return out, nil
}

// DiscoverStatistics returns placeholder statistics for Redash objects.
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

// DiscoverUsers returns Redash users from /api/users if authorized.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.HasUsers && len(sf.Users) == 0 {
		return []connectors.User{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Results []struct {
			Email      string  `json:"email"`
			Name       string  `json:"name"`
			DisabledAt *string `json:"disabled_at"`
		} `json:"results"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/users", c.authConfig(), nil, "redash", &resp); err != nil {
		return []connectors.User{}, nil
	}
	var out []connectors.User
	for _, u := range resp.Results {
		uname := u.Email
		if uname == "" {
			uname = u.Name
		}
		if uname != "" && sf.AllowsUser(uname) {
			out = append(out, connectors.User{Username: uname, IsLocked: u.DisabledAt != nil})
		}
	}
	return out, nil
}
