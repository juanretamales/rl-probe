package salesforce

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Salesforce REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Salesforce (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Salesforce connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, 443, 443, "salesforce")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "salesforce"
}

// Connect verifies Salesforce REST API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Salesforce /services/data/v60.0/sobjects.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/services/data/v60.0/sobjects", c.cfg.Auth, nil, "salesforce")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Salesforce metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{Name: "salesforce", Version: "v60.0"}, nil
}

// DiscoverStructures returns Salesforce SObjects.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		SObjects []struct {
			Name      string `json:"name"`
			Queryable bool   `json:"queryable"`
		} `json:"sobjects"`
	}
	if err := c.client.GetJSON(ctx, base, "/services/data/v60.0/sobjects", c.cfg.Auth, nil, "salesforce", &resp); err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, obj := range resp.SObjects {
		if obj.Name != "" && sf.AllowsObject(db, "sobjects", obj.Name) {
			out = append(out, connectors.Structure{Database: db, Schema: "sobjects", Name: obj.Name, Type: "sobject"})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns SObject fields via /services/data/v60.0/sobjects/{name}/describe.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		var desc struct {
			Fields []struct {
				Name     string `json:"name"`
				Type     string `json:"type"`
				Nillable bool   `json:"nillable"`
			} `json:"fields"`
		}
		path := "/services/data/v60.0/sobjects/" + url.PathEscape(s.Name) + "/describe"
		if err := c.client.GetJSON(ctx, base, path, c.cfg.Auth, nil, "salesforce", &desc); err != nil {
			continue
		}
		for _, f := range desc.Fields {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: f.Name, Type: f.Type, IsPK: f.Name == "Id", Nullable: f.Nillable,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns placeholder statistics for discovered SObjects.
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
