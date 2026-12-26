package alertmanager

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Prometheus/Grafana Alertmanager connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Alertmanager (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Alertmanager connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 9093, "alertmanager")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "alertmanager"
}

// Connect verifies Alertmanager API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Alertmanager /api/v2/status.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/api/v2/status", c.cfg.Auth, nil, "alertmanager")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Alertmanager version from /api/v2/status.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var st struct {
		VersionInfo struct {
			Version string `json:"version"`
		} `json:"versionInfo"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/v2/status", c.cfg.Auth, nil, "alertmanager", &st); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(st.VersionInfo.Version)
	if ver == "" {
		ver = "alertmanager-v2"
	}
	return &connectors.Metadata{Name: "alertmanager", Version: ver}, nil
}

// DiscoverStructures returns Alertmanager receivers and alert groups.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var receivers []struct {
		Name string `json:"name"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/v2/receivers", c.cfg.Auth, nil, "alertmanager", &receivers); err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, r := range receivers {
		if r.Name != "" && sf.AllowsObject(db, "receivers", r.Name) {
			out = append(out, connectors.Structure{Database: db, Schema: "receivers", Name: r.Name, Type: "alert_receiver"})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns standard alert routing fields per receiver.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	stdFields := []struct{ name, typ string }{
		{"alertname", "string"},
		{"severity", "string"},
		{"status", "string"},
		{"startsAt", "timestamp"},
	}
	var out []connectors.Field
	for _, s := range structs {
		for _, f := range stdFields {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: f.name, Type: f.typ, Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns active alert count from /api/v2/alerts per receiver.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var alerts []struct {
		Receivers []struct {
			Name string `json:"name"`
		} `json:"receivers"`
	}
	_ = c.client.GetJSON(ctx, base, "/api/v2/alerts", c.cfg.Auth, nil, "alertmanager", &alerts)
	counts := map[string]int64{}
	for _, a := range alerts {
		for _, r := range a.Receivers {
			counts[r.Name]++
		}
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, s := range structs {
		out = append(out, connectors.Statistic{
			Database: s.Database, Schema: s.Schema, Table: s.Name,
			RowCount: counts[s.Name],
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Alertmanager does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
