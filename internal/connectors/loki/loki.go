package loki

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Grafana Loki connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
	TenantID string
}

// Connector implements connectors.Connector for Grafana Loki (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Loki connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 3100, "loki")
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
	return "loki"
}

// Connect verifies Loki readiness.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Loki /loki/api/v1/labels.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/loki/api/v1/labels", c.cfg.Auth, c.headers(), "loki")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Loki build info.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var bi struct {
		Version string `json:"version"`
	}
	if err := c.client.GetJSON(ctx, base, "/loki/api/v1/status/buildinfo", c.cfg.Auth, c.headers(), "loki", &bi); err != nil {
		if err2 := c.Ping(ctx); err2 != nil {
			return nil, err2
		}
		return &connectors.Metadata{Name: "loki", Version: "loki-api"}, nil
	}
	ver := strings.TrimSpace(bi.Version)
	if ver == "" {
		ver = "loki-api"
	}
	return &connectors.Metadata{Name: "loki", Version: ver}, nil
}

func (c *Connector) listLabels(ctx context.Context) ([]string, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Data []string `json:"data"`
	}
	if err := c.client.GetJSON(ctx, base, "/loki/api/v1/labels", c.cfg.Auth, c.headers(), "loki", &resp); err != nil {
		return nil, err
	}
	sort.Strings(resp.Data)
	return resp.Data, nil
}

func (c *Connector) listLabelValues(ctx context.Context, label string) ([]string, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Data []string `json:"data"`
	}
	path := "/loki/api/v1/label/" + url.PathEscape(label) + "/values"
	if err := c.client.GetJSON(ctx, base, path, c.cfg.Auth, c.headers(), "loki", &resp); err != nil {
		return nil, err
	}
	sort.Strings(resp.Data)
	return resp.Data, nil
}

// DiscoverStructures returns log streams grouped by primary label (job/app/service_name) or labels.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	labels, err := c.listLabels(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	primary := ""
	for _, cand := range []string{"service_name", "job", "app", "container"} {
		for _, l := range labels {
			if l == cand {
				primary = cand
				break
			}
		}
		if primary != "" {
			break
		}
	}
	if primary != "" {
		vals, err := c.listLabelValues(ctx, primary)
		if err == nil {
			for _, v := range vals {
				if sf.AllowsObject(db, primary, v) {
					out = append(out, connectors.Structure{Database: db, Schema: primary, Name: v, Type: "log_stream"})
				}
			}
		}
	}
	if len(out) == 0 && len(labels) > 0 && sf.AllowsObject(db, "labels", "loki_streams") {
		out = append(out, connectors.Structure{Database: db, Schema: "labels", Name: "loki_streams", Type: "log_stream"})
	}
	return out, nil
}

// DiscoverFields returns Loki labels as fields on discovered structures.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	labels, err := c.listLabels(ctx)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		for _, l := range labels {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: l, Type: "string", Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns label counts for each discovered stream.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	labels, err := c.listLabels(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, s := range structs {
		out = append(out, connectors.Statistic{
			Database: s.Database, Schema: s.Schema, Table: s.Name,
			RowCount: int64(len(labels)),
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Loki OSS does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
