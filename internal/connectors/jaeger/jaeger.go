package jaeger

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Jaeger Query API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Jaeger (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Jaeger connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 16686, "jaeger")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "jaeger"
}

// Connect verifies Jaeger API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Jaeger /api/services.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/api/services", c.cfg.Auth, nil, "jaeger")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Jaeger metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{Name: "jaeger", Version: "jaeger-api"}, nil
}

func (c *Connector) listServices(ctx context.Context) ([]string, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Data []string `json:"data"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/services", c.cfg.Auth, nil, "jaeger", &resp); err != nil {
		return nil, err
	}
	sort.Strings(resp.Data)
	return resp.Data, nil
}

func (c *Connector) listOperations(ctx context.Context, service string) ([]string, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Data []string `json:"data"`
	}
	path := "/api/services/" + url.PathEscape(service) + "/operations"
	if err := c.client.GetJSON(ctx, base, path, c.cfg.Auth, nil, "jaeger", &resp); err != nil {
		return nil, err
	}
	sort.Strings(resp.Data)
	return resp.Data, nil
}

// DiscoverStructures returns traced services.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	svcs, err := c.listServices(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, svc := range svcs {
		if sf.AllowsObject(db, "services", svc) {
			out = append(out, connectors.Structure{Database: db, Schema: "services", Name: svc, Type: "trace_service"})
		}
	}
	return out, nil
}

// DiscoverFields returns Jaeger span operations per service.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		ops, err := c.listOperations(ctx, s.Name)
		if err != nil {
			continue
		}
		for _, op := range ops {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: op, Type: "operation", Nullable: false,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns operation count per service.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, s := range structs {
		ops, _ := c.listOperations(ctx, s.Name)
		out = append(out, connectors.Statistic{
			Database: s.Database, Schema: s.Schema, Table: s.Name,
			RowCount: int64(len(ops)),
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Jaeger Query API does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
