package druid

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Apache Druid Coordinator REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Apache Druid (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Apache Druid connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8081, "druid")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "druid"
}

// Connect verifies Druid Coordinator connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Druid /status.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/status", c.cfg.Auth, nil, "druid")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Druid version from /status.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var st struct {
		Version string `json:"version"`
	}
	if err := c.client.GetJSON(ctx, base, "/status", c.cfg.Auth, nil, "druid", &st); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(st.Version)
	if ver == "" {
		ver = "druid-api"
	}
	return &connectors.Metadata{Name: "druid", Version: ver}, nil
}

type druidDatasource struct {
	Name     string `json:"name"`
	Segments []struct {
		Dimensions string `json:"dimensions"`
		Metrics    string `json:"metrics"`
		Size       int64  `json:"size"`
	} `json:"segments"`
}

func (c *Connector) listDatasources(ctx context.Context) ([]druidDatasource, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var out []druidDatasource
	if err := c.client.GetJSON(ctx, base, "/druid/coordinator/v1/metadata/datasources?full", c.cfg.Auth, nil, "druid", &out); err != nil {
		// Fallback to simple list of names.
		var names []string
		if err2 := c.client.GetJSON(ctx, base, "/druid/coordinator/v1/datasources", c.cfg.Auth, nil, "druid", &names); err2 != nil {
			return nil, err
		}
		for _, n := range names {
			out = append(out, druidDatasource{Name: n})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverStructures returns Druid datasources.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	list, err := c.listDatasources(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, ds := range list {
		if ds.Name != "" && sf.AllowsObject(db, "datasources", ds.Name) {
			out = append(out, connectors.Structure{Database: db, Schema: "datasources", Name: ds.Name, Type: "datasource"})
		}
	}
	return out, nil
}

// DiscoverFields returns dimensions, metrics, and __time per Druid datasource.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	list, err := c.listDatasources(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Field
	for _, ds := range list {
		if ds.Name == "" || !sf.AllowsObject(db, "datasources", ds.Name) {
			continue
		}
		out = append(out, connectors.Field{
			Database: db, Schema: "datasources", Table: ds.Name,
			Name: "__time", Type: "timestamp", IsPK: true,
		})
		seen := map[string]bool{"__time": true}
		for _, seg := range ds.Segments {
			for _, dim := range strings.Split(seg.Dimensions, ",") {
				dim = strings.TrimSpace(dim)
				if dim != "" && !seen[dim] {
					seen[dim] = true
					out = append(out, connectors.Field{
						Database: db, Schema: "datasources", Table: ds.Name,
						Name: dim, Type: "dimension", Nullable: true,
					})
				}
			}
			for _, m := range strings.Split(seg.Metrics, ",") {
				m = strings.TrimSpace(m)
				if m != "" && !seen[m] {
					seen[m] = true
					out = append(out, connectors.Field{
						Database: db, Schema: "datasources", Table: ds.Name,
						Name: m, Type: "metric", Nullable: true,
					})
				}
			}
		}
	}
	return out, nil
}

// DiscoverStatistics returns segment size and count per Druid datasource.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	list, err := c.listDatasources(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	base, _ := c.baseURL()
	var out []connectors.Statistic
	for _, ds := range list {
		if ds.Name == "" || !sf.AllowsObject(db, "datasources", ds.Name) {
			continue
		}
		var totalSize int64
		for _, seg := range ds.Segments {
			totalSize += seg.Size
		}
		if totalSize == 0 && base != "" {
			var tierInfo struct {
				Segments struct {
					Size int64 `json:"size"`
				} `json:"segments"`
			}
			if err := c.client.GetJSON(ctx, base, "/druid/coordinator/v1/datasources/"+url.PathEscape(ds.Name)+"/tiers", c.cfg.Auth, nil, "druid", &tierInfo); err == nil {
				totalSize = tierInfo.Segments.Size
			}
		}
		out = append(out, connectors.Statistic{
			Database: db, Schema: "datasources", Table: ds.Name,
			RowCount: int64(len(ds.Segments)), Size: totalSize,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Druid Coordinator OSS does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
