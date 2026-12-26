package influxdb

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only InfluxDB v2 HTTP API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for InfluxDB v2 (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only InfluxDB connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8086, "influxdb")
}

func (c *Connector) authConfig() restutil.AuthConfig {
	auth := c.cfg.Auth
	if auth.Token != "" && strings.TrimSpace(auth.AuthHeader) == "" {
		// InfluxDB v2 uses "Authorization: Token <token>".
		auth.AuthHeader = "Authorization"
		if !strings.HasPrefix(auth.Token, "Token ") && !strings.HasPrefix(auth.Token, "Bearer ") {
			auth.Token = "Token " + auth.Token
		}
	}
	return auth
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "influxdb"
}

// Connect verifies InfluxDB health.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks InfluxDB /health.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/health", c.authConfig(), nil, "influxdb")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns InfluxDB version from /health.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var h struct {
		Version string `json:"version"`
	}
	if err := c.client.GetJSON(ctx, base, "/health", c.authConfig(), nil, "influxdb", &h); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(h.Version)
	if ver == "" {
		ver = "influxdb-v2"
	}
	return &connectors.Metadata{Name: "influxdb", Version: ver}, nil
}

// DiscoverStructures returns InfluxDB buckets via /api/v2/buckets.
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
		Buckets []struct {
			Name  string `json:"name"`
			OrgID string `json:"orgID"`
			Type  string `json:"type"`
		} `json:"buckets"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/v2/buckets", c.authConfig(), nil, "influxdb", &resp); err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, b := range resp.Buckets {
		if b.Type == "system" || b.Name == "" {
			continue
		}
		if sf.AllowsObject(db, "buckets", b.Name) {
			out = append(out, connectors.Structure{Database: db, Schema: "buckets", Name: b.Name, Type: "bucket"})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns standard InfluxDB line-protocol fields per bucket.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	std := []struct{ name, typ string }{
		{"_time", "timestamp"},
		{"_measurement", "string"},
		{"_field", "string"},
		{"_value", "float64"},
	}
	var out []connectors.Field
	for _, s := range structs {
		for _, f := range std {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: f.name, Type: f.typ, IsPK: f.name == "_time", Nullable: f.name != "_time",
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns bucket statistics.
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

// DiscoverUsers returns InfluxDB users from /api/v2/users if authorized.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.HasUsers && len(sf.Users) == 0 {
		return []connectors.User{}, nil
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Users []struct {
			Name   string `json:"name"`
			Status string `json:"status"`
		} `json:"users"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/v2/users", c.authConfig(), nil, "influxdb", &resp); err != nil {
		return []connectors.User{}, nil
	}
	var out []connectors.User
	for _, u := range resp.Users {
		if u.Name != "" && sf.AllowsUser(u.Name) {
			out = append(out, connectors.User{
				Username: u.Name,
				IsLocked: strings.EqualFold(u.Status, "inactive"),
			})
		}
	}
	return out, nil
}
