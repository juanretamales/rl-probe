package pinot

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Apache Pinot Controller REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Apache Pinot (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Apache Pinot connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 9000, "pinot")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "pinot"
}

// Connect verifies Pinot Controller health.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Pinot /tables.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/tables", c.cfg.Auth, nil, "pinot")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Pinot version from /version.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var verMap map[string]string
	if err := c.client.GetJSON(ctx, base, "/version", c.cfg.Auth, nil, "pinot", &verMap); err != nil {
		if err2 := c.Ping(ctx); err2 != nil {
			return nil, err2
		}
		return &connectors.Metadata{Name: "pinot", Version: "pinot-api"}, nil
	}
	for _, v := range verMap {
		if strings.TrimSpace(v) != "" {
			return &connectors.Metadata{Name: "pinot", Version: strings.TrimSpace(v)}, nil
		}
	}
	return &connectors.Metadata{Name: "pinot", Version: "pinot-api"}, nil
}

// DiscoverStructures returns Pinot tables from /tables.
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
		Tables []string `json:"tables"`
	}
	if err := c.client.GetJSON(ctx, base, "/tables", c.cfg.Auth, nil, "pinot", &resp); err != nil {
		return nil, err
	}
	sort.Strings(resp.Tables)
	db := c.dbName()
	var out []connectors.Structure
	for _, tbl := range resp.Tables {
		if tbl != "" && sf.AllowsObject(db, "tables", tbl) {
			out = append(out, connectors.Structure{Database: db, Schema: "tables", Name: tbl, Type: "table"})
		}
	}
	return out, nil
}

// DiscoverFields returns Pinot schema fields from /schemas/{table}.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	type fieldSpec struct {
		Name     string `json:"name"`
		DataType string `json:"dataType"`
	}
	var out []connectors.Field
	for _, s := range structs {
		var schema struct {
			Dimensions []fieldSpec `json:"dimensionFieldSpecs"`
			Metrics    []fieldSpec `json:"metricFieldSpecs"`
			DateTimes  []fieldSpec `json:"dateTimeFieldSpecs"`
		}
		if err := c.client.GetJSON(ctx, base, "/schemas/"+url.PathEscape(s.Name), c.cfg.Auth, nil, "pinot", &schema); err != nil {
			continue
		}
		for _, f := range append(append(schema.Dimensions, schema.Metrics...), schema.DateTimes...) {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: f.Name, Type: f.DataType, Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns reported table sizes from /tables/{table}/size.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, s := range structs {
		var sz struct {
			ReportedSizeInBytes int64 `json:"reportedSizeInBytes"`
		}
		_ = c.client.GetJSON(ctx, base, "/tables/"+url.PathEscape(s.Name)+"/size", c.cfg.Auth, nil, "pinot", &sz)
		out = append(out, connectors.Statistic{
			Database: s.Database, Schema: s.Schema, Table: s.Name,
			Size: sz.ReportedSizeInBytes,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Pinot Controller OSS does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
