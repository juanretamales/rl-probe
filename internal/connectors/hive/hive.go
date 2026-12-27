package hive

import (
	"context"
	"fmt"
	"strings"

	"github.com/beltran/gohive"

	"rl-probe/internal/connectors"
)

// Config defines connection settings for the Apache Hive (HiveServer2) connector.
type Config struct {
	TargetID string
	Host     string
	Port     int
	Database string
	User     string
	Password string
	AuthMode string // optional: "NONE" (default) or "NOSASL"
}

type cursorIface interface {
	Exec(ctx context.Context, query string)
	Err() error
	HasMore(ctx context.Context) bool
	FetchOne(ctx context.Context, dest ...interface{})
	Close()
}

type connIface interface {
	Cursor() cursorIface
	Close() error
}

type gohiveCursorWrap struct {
	c *gohive.Cursor
}

func (w *gohiveCursorWrap) Exec(ctx context.Context, query string) {
	w.c.Exec(ctx, query)
}

func (w *gohiveCursorWrap) Err() error {
	return w.c.Err
}

func (w *gohiveCursorWrap) HasMore(ctx context.Context) bool {
	return w.c.HasMore(ctx)
}

func (w *gohiveCursorWrap) FetchOne(ctx context.Context, dest ...interface{}) {
	w.c.FetchOne(ctx, dest...)
}

func (w *gohiveCursorWrap) Close() {
	w.c.Close()
}

type gohiveConnWrap struct {
	conn *gohive.Connection
}

func (w *gohiveConnWrap) Cursor() cursorIface {
	return &gohiveCursorWrap{c: w.conn.Cursor()}
}

func (w *gohiveConnWrap) Close() error {
	return w.conn.Close()
}

// Connector implements Read-Only V1 metadata discovery for Apache Hive.
type Connector struct {
	cfg     Config
	conn    connIface
	dialFn  func() (connIface, error)
}

// NewConnector creates a new Read-Only Apache Hive connector.
func NewConnector(cfg Config) *Connector {
	c := &Connector{cfg: cfg}
	c.dialFn = c.defaultDial
	return c
}

func (c *Connector) defaultDial() (connIface, error) {
	host := strings.TrimSpace(c.cfg.Host)
	if host == "" {
		host = "127.0.0.1"
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 10000
	}
	auth := strings.TrimSpace(c.cfg.AuthMode)
	if auth == "" {
		auth = "NONE"
	}
	hcfg := gohive.NewConnectConfiguration()
	hcfg.Service = "hive"
	if strings.TrimSpace(c.cfg.User) != "" {
		hcfg.Username = strings.TrimSpace(c.cfg.User)
	} else {
		hcfg.Username = "hive"
	}
	if c.cfg.Password != "" {
		hcfg.Password = c.cfg.Password
	}
	if strings.TrimSpace(c.cfg.Database) != "" {
		hcfg.Database = strings.TrimSpace(c.cfg.Database)
	}
	conn, err := gohive.Connect(host, port, auth, hcfg)
	if err != nil {
		return nil, fmt.Errorf("hive connect %s:%d: %w", host, port, err)
	}
	return &gohiveConnWrap{conn: conn}, nil
}

// Connect establishes a connection to HiveServer2 and verifies it with Ping.
func (c *Connector) Connect(ctx context.Context) error {
	if c.conn == nil {
		conn, err := c.dialFn()
		if err != nil {
			return err
		}
		c.conn = conn
	}
	return c.Ping(ctx)
}

// Ping verifies HiveServer2 connectivity with SELECT 1.
func (c *Connector) Ping(ctx context.Context) error {
	if c.conn == nil {
		if err := c.Connect(ctx); err != nil {
			return err
		}
	}
	cur := c.conn.Cursor()
	defer cur.Close()
	cur.Exec(ctx, "SELECT 1")
	if err := cur.Err(); err != nil {
		return fmt.Errorf("hive ping: %w", err)
	}
	return nil
}

// Close closes the HiveServer2 connection.
func (c *Connector) Close() error {
	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		return err
	}
	return nil
}

// DiscoverMetadata returns Hive engine and version metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if c.conn == nil {
		if err := c.Connect(ctx); err != nil {
			return nil, err
		}
	}
	cur := c.conn.Cursor()
	defer cur.Close()
	cur.Exec(ctx, "SELECT version()")
	version := "4.0.0"
	if cur.Err() == nil && cur.HasMore(ctx) {
		var v string
		cur.FetchOne(ctx, &v)
		if cur.Err() == nil && strings.TrimSpace(v) != "" {
			version = strings.TrimSpace(v)
		}
	}
	return &connectors.Metadata{
		Name:    "hive",
		Version: version,
	}, nil
}

func quoteIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

func (c *Connector) listDatabases(ctx context.Context) ([]string, error) {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return []string{strings.TrimSpace(c.cfg.Database)}, nil
	}
	cur := c.conn.Cursor()
	defer cur.Close()
	cur.Exec(ctx, "SHOW DATABASES")
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("hive SHOW DATABASES: %w", err)
	}
	var dbs []string
	for cur.HasMore(ctx) {
		var db string
		cur.FetchOne(ctx, &db)
		if cur.Err() != nil {
			return nil, cur.Err()
		}
		db = strings.TrimSpace(db)
		if db != "" {
			dbs = append(dbs, db)
		}
	}
	return dbs, nil
}

// DiscoverStructures lists tables across allowed Hive databases.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	if c.conn == nil {
		if err := c.Connect(ctx); err != nil {
			return nil, err
		}
	}
	dbs, err := c.listDatabases(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)

	var out []connectors.Structure
	for _, db := range dbs {
		if !filter.AllowsDatabase(db) {
			continue
		}
		cur := c.conn.Cursor()
		cur.Exec(ctx, fmt.Sprintf("SHOW TABLES IN %s", quoteIdent(db)))
		if err := cur.Err(); err != nil {
			cur.Close()
			return nil, fmt.Errorf("hive SHOW TABLES IN %s: %w", db, err)
		}
		for cur.HasMore(ctx) {
			var tbl string
			cur.FetchOne(ctx, &tbl)
			if cur.Err() != nil {
				cur.Close()
				return nil, cur.Err()
			}
			tbl = strings.TrimSpace(tbl)
			if tbl == "" || !filter.AllowsObject(db, db, tbl) {
				continue
			}
			out = append(out, connectors.Structure{
				Database: db,
				Schema:   db,
				Name:     tbl,
				Type:     "table",
			})
		}
		cur.Close()
	}
	return out, nil
}

// DiscoverFields returns columns for each discovered Hive table via DESCRIBE.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structures, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, st := range structures {
		cur := c.conn.Cursor()
		cur.Exec(ctx, fmt.Sprintf("DESCRIBE %s.%s", quoteIdent(st.Database), quoteIdent(st.Name)))
		if err := cur.Err(); err != nil {
			cur.Close()
			return nil, fmt.Errorf("hive DESCRIBE %s.%s: %w", st.Database, st.Name, err)
		}
		for cur.HasMore(ctx) {
			var colName, dataType, comment string
			cur.FetchOne(ctx, &colName, &dataType, &comment)
			if cur.Err() != nil {
				cur.Close()
				return nil, cur.Err()
			}
			colName = strings.TrimSpace(colName)
			dataType = strings.TrimSpace(dataType)
			if colName == "" || strings.HasPrefix(colName, "#") {
				break
			}
			out = append(out, connectors.Field{
				Database: st.Database,
				Schema:   st.Schema,
				Table:    st.Name,
				Name:     colName,
				Type:     dataType,
				Nullable: true,
			})
		}
		cur.Close()
	}
	return out, nil
}

// DiscoverStatistics returns row counts for discovered Hive tables.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structures, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structures))
	for _, st := range structures {
		var count int64
		cur := c.conn.Cursor()
		cur.Exec(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s.%s", quoteIdent(st.Database), quoteIdent(st.Name)))
		if cur.Err() == nil && cur.HasMore(ctx) {
			cur.FetchOne(ctx, &count)
		}
		cur.Close()
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: count,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in Read-Only V1 for Hive.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
