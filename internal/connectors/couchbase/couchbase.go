package couchbase

import (
	"context"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Couchbase Server REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Couchbase (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Couchbase connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8091, "couchbase")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "couchbase"
}

// Connect verifies Couchbase cluster REST API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Couchbase /pools.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/pools", c.cfg.Auth, nil, "couchbase")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Couchbase cluster version from /pools.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var pools struct {
		ImplVersion string `json:"implementationVersion"`
	}
	if err := c.client.GetJSON(ctx, base, "/pools", c.cfg.Auth, nil, "couchbase", &pools); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(pools.ImplVersion)
	if ver == "" {
		ver = "couchbase-api"
	}
	return &connectors.Metadata{Name: "couchbase", Version: ver}, nil
}

type cbBucket struct {
	Name       string `json:"name"`
	BucketType string `json:"bucketType"`
	BasicStats struct {
		ItemCount int64 `json:"itemCount"`
		DiskUsed  int64 `json:"diskUsed"`
	} `json:"basicStats"`
}

func (c *Connector) listBuckets(ctx context.Context) ([]cbBucket, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var buckets []cbBucket
	if err := c.client.GetJSON(ctx, base, "/pools/default/buckets", c.cfg.Auth, nil, "couchbase", &buckets); err != nil {
		return nil, err
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].Name < buckets[j].Name })
	return buckets, nil
}

// DiscoverStructures returns Couchbase buckets.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	buckets, err := c.listBuckets(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, b := range buckets {
		if b.Name != "" && sf.AllowsObject(db, "buckets", b.Name) {
			out = append(out, connectors.Structure{Database: db, Schema: "buckets", Name: b.Name, Type: "bucket"})
		}
	}
	return out, nil
}

// DiscoverFields returns standard document fields per Couchbase bucket.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		out = append(out,
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "meta.id", Type: "string", IsPK: true},
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "doc", Type: "json", Nullable: true},
		)
	}
	return out, nil
}

// DiscoverStatistics returns item counts and disk usage per Couchbase bucket.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	buckets, err := c.listBuckets(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Statistic
	for _, b := range buckets {
		if b.Name != "" && sf.AllowsObject(db, "buckets", b.Name) {
			out = append(out, connectors.Statistic{
				Database: db, Schema: "buckets", Table: b.Name,
				RowCount: b.BasicStats.ItemCount, Size: b.BasicStats.DiskUsed,
			})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
