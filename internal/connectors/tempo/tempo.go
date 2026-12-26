package tempo

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Grafana Tempo connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
	TenantID string
}

// Connector implements connectors.Connector for Grafana Tempo (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Tempo connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 3200, "tempo")
}

func (c *Connector) headers() map[string]string {
	if strings.TrimSpace(c.cfg.TenantID) != "" {
		return map[string]string{"X-Scope-OrgID": strings.TrimSpace(c.cfg.TenantID)}
	}
	return nil
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "tempo"
}

// Connect verifies Tempo readiness.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Tempo /api/search/tags.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/api/search/tags", c.cfg.Auth, c.headers(), "tempo")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Tempo build info.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var bi struct {
		Version string `json:"version"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/status/buildinfo", c.cfg.Auth, c.headers(), "tempo", &bi); err != nil {
		if err2 := c.Ping(ctx); err2 != nil {
			return nil, err2
		}
		return &connectors.Metadata{Name: "tempo", Version: "tempo-api"}, nil
	}
	ver := strings.TrimSpace(bi.Version)
	if ver == "" {
		ver = "tempo-api"
	}
	return &connectors.Metadata{Name: "tempo", Version: ver}, nil
}

func (c *Connector) listTags(ctx context.Context) ([]string, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		TagNames []string `json:"tagNames"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/search/tags", c.cfg.Auth, c.headers(), "tempo", &resp); err != nil {
		return nil, err
	}
	sort.Strings(resp.TagNames)
	return resp.TagNames, nil
}

// DiscoverStructures returns traced services or the root tempo_traces structure.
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
	var svcs struct {
		TagValues []string `json:"tagValues"`
	}
	var out []connectors.Structure
	if err := c.client.GetJSON(ctx, base, "/api/search/tag/service.name/values", c.cfg.Auth, c.headers(), "tempo", &svcs); err == nil {
		sort.Strings(svcs.TagValues)
		for _, s := range svcs.TagValues {
			if sf.AllowsObject(db, "traces", s) {
				out = append(out, connectors.Structure{Database: db, Schema: "traces", Name: s, Type: "trace_service"})
			}
		}
	}
	if len(out) == 0 && sf.AllowsObject(db, "traces", "tempo_traces") {
		out = append(out, connectors.Structure{Database: db, Schema: "traces", Name: "tempo_traces", Type: "trace_service"})
	}
	return out, nil
}

// DiscoverFields returns Tempo span tags as fields on discovered structures.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	tags, err := c.listTags(ctx)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		for _, tag := range tags {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: tag, Type: "string", Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns tag count statistics per discovered service.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	tags, err := c.listTags(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, s := range structs {
		out = append(out, connectors.Statistic{
			Database: s.Database, Schema: s.Schema, Table: s.Name,
			RowCount: int64(len(tags)),
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Tempo OSS does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
