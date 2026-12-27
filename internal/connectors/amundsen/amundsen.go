package amundsen

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config defines connection settings for the Amundsen Metadata Service connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Auth     restutil.AuthConfig
}

// Connector implements Read-Only V1 metadata discovery for Amundsen.
type Connector struct {
	cfg     Config
	client  *restutil.Client
	baseURL string
}

type popularTable struct {
	Database string `json:"database"`
	Cluster  string `json:"cluster"`
	Schema   string `json:"schema"`
	Name     string `json:"name"`
	Key      string `json:"key"`
}

type popularTablesResponse struct {
	PopularTables []popularTable `json:"popular_tables"`
}

type tableDetailResponse struct {
	Columns []struct {
		Name    string `json:"name"`
		ColType string `json:"col_type"`
	} `json:"columns"`
}

// NewConnector creates a new Read-Only Amundsen connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:    cfg,
		client: restutil.NewClient(),
	}
}

func (c *Connector) ensureClient() error {
	if c.client == nil {
		c.client = restutil.NewClient()
	}
	if c.baseURL == "" {
		u, err := restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 5000, "amundsen")
		if err != nil {
			return err
		}
		c.baseURL = u
	}
	return nil
}

// Connect establishes and verifies connectivity to Amundsen Metadata Service.
func (c *Connector) Connect(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	return c.Ping(ctx)
}

// Ping checks Amundsen /healthcheck.
func (c *Connector) Ping(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	_, err := c.client.Get(ctx, c.baseURL, "/healthcheck", c.cfg.Auth, nil, "amundsen")
	return err
}

// Close closes underlying HTTP client resources.
func (c *Connector) Close() error {
	if c.client != nil {
		c.client.Close()
	}
	return nil
}

// DiscoverMetadata returns Amundsen metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "amundsen",
		Version: "v1",
	}, nil
}

func (c *Connector) fetchPopularTables(ctx context.Context) ([]popularTable, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}
	var resp popularTablesResponse
	if err := c.client.GetJSON(ctx, c.baseURL, "/popular_tables/", c.cfg.Auth, nil, "amundsen", &resp); err != nil {
		return nil, err
	}
	return resp.PopularTables, nil
}

func normalizeTableCoords(pt popularTable) (db, schema, name string) {
	db = strings.TrimSpace(pt.Database)
	if db == "" {
		db = "amundsen"
	}
	schema = strings.TrimSpace(pt.Schema)
	if schema == "" {
		schema = "default"
	}
	name = strings.TrimSpace(pt.Name)
	return db, schema, name
}

// DiscoverStructures lists tables exposed by Amundsen Metadata Service.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	tables, err := c.fetchPopularTables(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	var out []connectors.Structure
	for _, pt := range tables {
		db, schema, name := normalizeTableCoords(pt)
		if name == "" || !filter.AllowsObject(db, schema, name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: db,
			Schema:   schema,
			Name:     name,
			Type:     "table",
		})
	}
	return out, nil
}

// DiscoverFields returns columns for discovered Amundsen tables.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	tables, err := c.fetchPopularTables(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	var out []connectors.Field
	for _, pt := range tables {
		db, schema, name := normalizeTableCoords(pt)
		if name == "" || !filter.AllowsObject(db, schema, name) {
			continue
		}
		added := false
		if strings.TrimSpace(pt.Key) != "" {
			var detail tableDetailResponse
			path := fmt.Sprintf("/table/%s", url.PathEscape(pt.Key))
			if err := c.client.GetJSON(ctx, c.baseURL, path, c.cfg.Auth, nil, "amundsen", &detail); err == nil {
				for _, col := range detail.Columns {
					typ := strings.TrimSpace(col.ColType)
					if typ == "" {
						typ = "string"
					}
					out = append(out, connectors.Field{
						Database: db,
						Schema:   schema,
						Table:    name,
						Name:     col.Name,
						Type:     typ,
						Nullable: true,
					})
					added = true
				}
			}
		}
		if !added {
			out = append(out,
				connectors.Field{Database: db, Schema: schema, Table: name, Name: "table_name", Type: "string", IsPK: true},
				connectors.Field{Database: db, Schema: schema, Table: name, Name: "table_key", Type: "string"},
			)
		}
	}
	return out, nil
}

// DiscoverStatistics returns basic entries for discovered Amundsen tables.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structures, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structures))
	for _, st := range structures {
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: 0,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in Read-Only V1 for Amundsen.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
