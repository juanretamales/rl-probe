package graphite

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Graphite Web API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Graphite (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Graphite connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 80, "graphite")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "graphite"
}

// Connect verifies Graphite API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Graphite /metrics/find?query=*.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/metrics/find?query=*", c.cfg.Auth, nil, "graphite")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Graphite metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{Name: "graphite", Version: "graphite-web"}, nil
}

// DiscoverStructures lists Graphite metric series via /metrics/index.json (fallback /metrics/find?query=*).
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
	var series []string
	if err := c.client.GetJSON(ctx, base, "/metrics/index.json", c.cfg.Auth, nil, "graphite", &series); err != nil {
		var nodes []struct {
			ID   string `json:"id"`
			Text string `json:"text"`
		}
		if err2 := c.client.GetJSON(ctx, base, "/metrics/find?query=*", c.cfg.Auth, nil, "graphite", &nodes); err2 != nil {
			return nil, err2
		}
		for _, n := range nodes {
			name := n.ID
			if name == "" {
				name = n.Text
			}
			if name != "" {
				series = append(series, name)
			}
		}
	}
	sort.Strings(series)
	var out []connectors.Structure
	for _, s := range series {
		schema := "metrics"
		if idx := strings.Index(s, "."); idx > 0 {
			schema = s[:idx]
		}
		if sf.AllowsObject(db, schema, s) {
			out = append(out, connectors.Structure{Database: db, Schema: schema, Name: s, Type: "metric_series"})
		}
	}
	return out, nil
}

// DiscoverFields returns standard time-series fields for each Graphite metric.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		out = append(out,
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "timestamp", Type: "int64", IsPK: true},
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "value", Type: "float64", Nullable: true},
		)
	}
	return out, nil
}

// DiscoverStatistics returns placeholder statistics for discovered Graphite metrics.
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

// DiscoverUsers returns an empty slice (Graphite Web does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
