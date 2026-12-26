package flink

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Apache Flink JobManager REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Apache Flink (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Apache Flink connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8081, "flink")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "flink"
}

// Connect verifies Flink JobManager REST API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Flink /overview.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/overview", c.cfg.Auth, nil, "flink")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Flink version from /overview.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var ov struct {
		FlinkVersion string `json:"flink-version"`
	}
	if err := c.client.GetJSON(ctx, base, "/overview", c.cfg.Auth, nil, "flink", &ov); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(ov.FlinkVersion)
	if ver == "" {
		ver = "flink-api"
	}
	return &connectors.Metadata{Name: "flink", Version: ver}, nil
}

// DiscoverStructures returns Flink jobs from /jobs/overview.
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
		Jobs []struct {
			JID  string `json:"jid"`
			Name string `json:"name"`
		} `json:"jobs"`
	}
	if err := c.client.GetJSON(ctx, base, "/jobs/overview", c.cfg.Auth, nil, "flink", &resp); err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, j := range resp.Jobs {
		name := j.Name
		if name == "" {
			name = j.JID
		}
		if name != "" && sf.AllowsObject(db, "jobs", name) {
			out = append(out, connectors.Structure{Database: db, Schema: "jobs", Name: name, Type: "streaming_job"})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns standard Flink job metadata fields.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		out = append(out,
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "jid", Type: "string", IsPK: true},
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "state", Type: "string", Nullable: false},
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "duration", Type: "int64", Nullable: true},
		)
	}
	return out, nil
}

// DiscoverStatistics returns placeholder statistics for discovered Flink jobs.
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

// DiscoverUsers returns an empty slice (Flink JobManager does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
