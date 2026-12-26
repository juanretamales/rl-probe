package kafkaconnect

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Kafka Connect REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Kafka Connect (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Kafka Connect connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8083, "kafkaconnect")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "kafkaconnect"
}

// Connect verifies Kafka Connect REST API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Kafka Connect /.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/", c.cfg.Auth, nil, "kafkaconnect")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Kafka Connect version from /.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var root struct {
		Version string `json:"version"`
	}
	if err := c.client.GetJSON(ctx, base, "/", c.cfg.Auth, nil, "kafkaconnect", &root); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(root.Version)
	if ver == "" {
		ver = "kafka-connect"
	}
	return &connectors.Metadata{Name: "kafkaconnect", Version: ver}, nil
}

// DiscoverStructures returns Kafka Connect connectors from /connectors.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var names []string
	if err := c.client.GetJSON(ctx, base, "/connectors", c.cfg.Auth, nil, "kafkaconnect", &names); err != nil {
		return nil, err
	}
	sort.Strings(names)
	db := c.dbName()
	var out []connectors.Structure
	for _, n := range names {
		if n != "" && sf.AllowsObject(db, "connectors", n) {
			out = append(out, connectors.Structure{Database: db, Schema: "connectors", Name: n, Type: "connector"})
		}
	}
	return out, nil
}

// DiscoverFields returns connector config keys from /connectors/{name}/config (without values to avoid exposing secrets).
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
		var cfg map[string]string
		if err := c.client.GetJSON(ctx, base, "/connectors/"+url.PathEscape(s.Name)+"/config", c.cfg.Auth, nil, "kafkaconnect", &cfg); err != nil {
			continue
		}
		keys := make([]string, 0, len(cfg))
		for k := range cfg {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: k, Type: "config_key", Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns task count per Kafka Connect connector.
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
		var st struct {
			Tasks []any `json:"tasks"`
		}
		_ = c.client.GetJSON(ctx, base, "/connectors/"+url.PathEscape(s.Name)+"/status", c.cfg.Auth, nil, "kafkaconnect", &st)
		out = append(out, connectors.Statistic{
			Database: s.Database, Schema: s.Schema, Table: s.Name,
			RowCount: int64(len(st.Tasks)),
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Kafka Connect does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
