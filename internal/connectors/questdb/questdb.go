package questdb

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only QuestDB HTTP REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for QuestDB (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only QuestDB connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 9000, "questdb")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "questdb"
}

type execResp struct {
	Dataset [][]any `json:"dataset"`
}

func (c *Connector) execReadOnly(ctx context.Context, query string) ([][]any, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var out execResp
	path := "/exec?query=" + url.QueryEscape(query)
	if err := c.client.GetJSON(ctx, base, path, c.cfg.Auth, nil, "questdb", &out); err != nil {
		return nil, err
	}
	return out.Dataset, nil
}

// Connect verifies QuestDB HTTP API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping executes SELECT 1 on QuestDB /exec.
func (c *Connector) Ping(ctx context.Context) error {
	_, err := c.execReadOnly(ctx, "SELECT 1")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns QuestDB version via SELECT version().
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	rows, err := c.execReadOnly(ctx, "SELECT version()")
	if err != nil {
		if err2 := c.Ping(ctx); err2 != nil {
			return nil, err2
		}
		return &connectors.Metadata{Name: "questdb", Version: "questdb-http"}, nil
	}
	ver := "questdb-http"
	if len(rows) > 0 && len(rows[0]) > 0 {
		if s := strings.TrimSpace(fmt.Sprint(rows[0][0])); s != "" {
			ver = s
		}
	}
	return &connectors.Metadata{Name: "questdb", Version: ver}, nil
}

// DiscoverStructures returns QuestDB tables via SHOW TABLES.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	rows, err := c.execReadOnly(ctx, "SHOW TABLES")
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var names []string
	for _, r := range rows {
		if len(r) > 0 {
			name := strings.TrimSpace(fmt.Sprint(r[0]))
			if name != "" && sf.AllowsObject(db, "public", name) {
				names = append(names, name)
			}
		}
	}
	sort.Strings(names)
	out := make([]connectors.Structure, 0, len(names))
	for _, n := range names {
		out = append(out, connectors.Structure{Database: db, Schema: "public", Name: n, Type: "table"})
	}
	return out, nil
}

// DiscoverFields returns QuestDB columns via SHOW COLUMNS FROM '<table>'.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		safeTbl := strings.ReplaceAll(s.Name, "'", "''")
		rows, err := c.execReadOnly(ctx, fmt.Sprintf("SHOW COLUMNS FROM '%s'", safeTbl))
		if err != nil {
			continue
		}
		for _, r := range rows {
			if len(r) >= 2 {
				out = append(out, connectors.Field{
					Database: s.Database, Schema: s.Schema, Table: s.Name,
					Name: fmt.Sprint(r[0]), Type: fmt.Sprint(r[1]), Nullable: true,
				})
			}
		}
	}
	return out, nil
}

// DiscoverStatistics returns table statistics for QuestDB tables.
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

// DiscoverUsers returns an empty slice (QuestDB OSS HTTP API does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
