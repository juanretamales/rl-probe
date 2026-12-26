package lightdash

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Lightdash REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Lightdash (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Lightdash connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8080, "lightdash")
}

func (c *Connector) authConfig() restutil.AuthConfig {
	auth := c.cfg.Auth
	if auth.Token != "" && strings.TrimSpace(auth.AuthHeader) == "" {
		auth.AuthHeader = "Authorization"
		if !strings.HasPrefix(auth.Token, "ApiKey ") && !strings.HasPrefix(auth.Token, "Bearer ") {
			auth.Token = "ApiKey " + auth.Token
		}
	}
	return auth
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "lightdash"
}

// Connect verifies Lightdash API health.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Lightdash /api/v1/health.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/api/v1/health", c.authConfig(), nil, "lightdash")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Lightdash version from /api/v1/health.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var h struct {
		Results struct {
			Version string `json:"version"`
		} `json:"results"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/v1/health", c.authConfig(), nil, "lightdash", &h); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(h.Results.Version)
	if ver == "" {
		ver = "lightdash-v1"
	}
	return &connectors.Metadata{Name: "lightdash", Version: ver}, nil
}

// DiscoverStructures returns Lightdash dashboards across organization projects.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var projs struct {
		Results []struct {
			ProjectUUID string `json:"projectUuid"`
			Name        string `json:"name"`
		} `json:"results"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/v1/org/projects", c.authConfig(), nil, "lightdash", &projs); err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, p := range projs.Results {
		var dashes struct {
			Results []struct {
				Name string `json:"name"`
			} `json:"results"`
		}
		path := "/api/v1/projects/" + url.PathEscape(p.ProjectUUID) + "/dashboards"
		if err := c.client.GetJSON(ctx, base, path, c.authConfig(), nil, "lightdash", &dashes); err != nil {
			continue
		}
		schema := p.Name
		if schema == "" {
			schema = p.ProjectUUID
		}
		for _, d := range dashes.Results {
			if d.Name != "" && sf.AllowsObject(db, schema, d.Name) {
				out = append(out, connectors.Structure{Database: db, Schema: schema, Name: d.Name, Type: "dashboard"})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns standard dashboard fields.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		out = append(out,
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "uuid", Type: "string", IsPK: true},
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "name", Type: "string", Nullable: false},
		)
	}
	return out, nil
}

// DiscoverStatistics returns placeholder statistics for discovered dashboards.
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

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
