package dremio

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Dremio REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Dremio (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Dremio connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 9047, "dremio")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "dremio"
}

// Connect verifies Dremio API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Dremio /api/v3/catalog.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/api/v3/catalog", c.cfg.Auth, nil, "dremio")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Dremio metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{Name: "dremio", Version: "dremio-v3"}, nil
}

type catalogItem struct {
	ID   string   `json:"id"`
	Path []string `json:"path"`
	Type string   `json:"type"`
}

func (c *Connector) listCatalog(ctx context.Context) ([]catalogItem, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Data []catalogItem `json:"data"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/v3/catalog", c.cfg.Auth, nil, "dremio", &resp); err != nil {
		return nil, err
	}
	return resp.Data, nil
}

func splitPath(path []string, fallbackDB string) (string, string) {
	if len(path) == 0 {
		return fallbackDB, ""
	}
	if len(path) == 1 {
		return "root", path[0]
	}
	return strings.Join(path[:len(path)-1], "."), path[len(path)-1]
}

// DiscoverStructures returns Dremio catalog datasets/containers.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	items, err := c.listCatalog(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, it := range items {
		schema, name := splitPath(it.Path, db)
		if name == "" {
			continue
		}
		typ := strings.ToLower(it.Type)
		if typ == "" {
			typ = "dataset"
		}
		if sf.AllowsObject(db, schema, name) {
			out = append(out, connectors.Structure{Database: db, Schema: schema, Name: name, Type: typ})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns Dremio dataset fields via /api/v3/catalog/{id}.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	items, err := c.listCatalog(ctx)
	if err != nil {
		return nil, err
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Field
	for _, it := range items {
		schema, name := splitPath(it.Path, db)
		if name == "" || !sf.AllowsObject(db, schema, name) {
			continue
		}
		var detail struct {
			Fields []struct {
				Name string `json:"name"`
				Type struct {
					Name string `json:"name"`
				} `json:"type"`
			} `json:"fields"`
		}
		if err := c.client.GetJSON(ctx, base, "/api/v3/catalog/"+url.PathEscape(it.ID), c.cfg.Auth, nil, "dremio", &detail); err != nil {
			continue
		}
		for _, f := range detail.Fields {
			out = append(out, connectors.Field{
				Database: db, Schema: schema, Table: name,
				Name: f.Name, Type: f.Type.Name, Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns statistics for discovered Dremio datasets.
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

// DiscoverUsers returns an empty slice (Dremio REST v3 does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
