package vertica

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strings"

	_ "github.com/vertica/vertica-sql-go"

	"rl-probe/internal/connectors"
)

// Config defines connection settings for the Vertica connector.
type Config struct {
	TargetID string
	Host     string
	Port     int
	Database string
	User     string
	Password string
	DSN      string
}

// Connector implements Read-Only V1 metadata discovery for Vertica.
type Connector struct {
	cfg Config
	db  *sql.DB
}

// NewConnector creates a new Read-Only Vertica connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg}
}

func (c *Connector) dsn() string {
	if strings.TrimSpace(c.cfg.DSN) != "" {
		return strings.TrimSpace(c.cfg.DSN)
	}
	host := strings.TrimSpace(c.cfg.Host)
	if host == "" {
		host = "127.0.0.1"
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 5433
	}
	user := strings.TrimSpace(c.cfg.User)
	if user == "" {
		user = "dbadmin"
	}
	db := strings.TrimSpace(c.cfg.Database)
	if db == "" {
		db = "VMart"
	}
	if c.cfg.Password != "" {
		return fmt.Sprintf("vertica://%s:%s@%s:%d/%s",
			url.QueryEscape(user), url.QueryEscape(c.cfg.Password), host, port, url.PathEscape(db))
	}
	return fmt.Sprintf("vertica://%s@%s:%d/%s", url.QueryEscape(user), host, port, url.PathEscape(db))
}

func (c *Connector) dbName(ctx context.Context) string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	if c.db != nil {
		var name string
		if err := c.db.QueryRowContext(ctx, "SELECT current_database()").Scan(&name); err == nil && strings.TrimSpace(name) != "" {
			return strings.TrimSpace(name)
		}
	}
	return "VMart"
}

// Connect opens the Vertica SQL connection and verifies it with Ping.
func (c *Connector) Connect(ctx context.Context) error {
	if c.db == nil {
		db, err := sql.Open("vertica", c.dsn())
		if err != nil {
			return fmt.Errorf("vertica open: %w", err)
		}
		c.db = db
	}
	return c.Ping(ctx)
}

// Ping verifies Vertica connectivity.
func (c *Connector) Ping(ctx context.Context) error {
	if c.db == nil {
		if err := c.Connect(ctx); err != nil {
			return err
		}
	}
	return c.db.PingContext(ctx)
}

// Close closes the underlying Vertica database handle.
func (c *Connector) Close() error {
	if c.db != nil {
		err := c.db.Close()
		c.db = nil
		return err
	}
	return nil
}

// DiscoverMetadata returns Vertica engine and version metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	var ver string
	if err := c.db.QueryRowContext(ctx, "SELECT version()").Scan(&ver); err != nil {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "vertica",
		Version: strings.TrimSpace(ver),
	}, nil
}

// DiscoverStructures lists tables and views from v_catalog.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	dbName := c.dbName(ctx)
	if !filter.AllowsDatabase(dbName) {
		return nil, nil
	}

	const q = `
SELECT table_schema, table_name, 'table' AS object_type
FROM v_catalog.tables
WHERE is_system_table = false
UNION ALL
SELECT table_schema, table_name, 'view' AS object_type
FROM v_catalog.views
WHERE is_system_view = false
ORDER BY 1, 2`

	rows, err := c.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("vertica structures: %w", err)
	}
	defer rows.Close()

	var out []connectors.Structure
	for rows.Next() {
		var schema, name, typ string
		if err := rows.Scan(&schema, &name, &typ); err != nil {
			return nil, err
		}
		if !filter.AllowsObject(dbName, schema, name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   schema,
			Name:     name,
			Type:     typ,
		})
	}
	return out, rows.Err()
}

// DiscoverFields returns columns from v_catalog.columns.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	dbName := c.dbName(ctx)
	if !filter.AllowsDatabase(dbName) {
		return nil, nil
	}

	const q = `
SELECT table_schema, table_name, column_name, data_type, is_nullable
FROM v_catalog.columns
WHERE table_schema NOT IN ('v_catalog', 'v_monitor', 'v_internal', 'v_txtindex')
ORDER BY table_schema, table_name, ordinal_position`

	rows, err := c.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("vertica fields: %w", err)
	}
	defer rows.Close()

	var out []connectors.Field
	for rows.Next() {
		var schema, tbl, col, dtype string
		var nullable bool
		if err := rows.Scan(&schema, &tbl, &col, &dtype, &nullable); err != nil {
			return nil, err
		}
		if !filter.AllowsObject(dbName, schema, tbl) {
			continue
		}
		out = append(out, connectors.Field{
			Database: dbName,
			Schema:   schema,
			Table:    tbl,
			Name:     col,
			Type:     dtype,
			Nullable: nullable,
		})
	}
	return out, rows.Err()
}

// DiscoverStatistics returns row counts and storage sizes from v_monitor.projection_storage.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structures, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	dbName := c.dbName(ctx)

	type statVal struct {
		rows  int64
		bytes int64
	}
	statsMap := make(map[string]statVal)
	const q = `SELECT schema_name, anchor_table_name, COALESCE(SUM(row_count), 0), COALESCE(SUM(used_bytes), 0) FROM v_monitor.projection_storage GROUP BY schema_name, anchor_table_name`
	if rows, err := c.db.QueryContext(ctx, q); err == nil {
		defer rows.Close()
		for rows.Next() {
			var schema, tbl string
			var rc, sz int64
			if err := rows.Scan(&schema, &tbl, &rc, &sz); err == nil {
				statsMap[schema+"."+tbl] = statVal{rows: rc, bytes: sz}
			}
		}
	}

	out := make([]connectors.Statistic, 0, len(structures))
	for _, st := range structures {
		sv := statsMap[st.Schema+"."+st.Name]
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: sv.rows,
			Size:     sv.bytes,
		})
	}
	return out, nil
}

// DiscoverUsers lists Vertica database users from v_catalog.users.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	const q = `SELECT user_name, is_locked FROM v_catalog.users ORDER BY user_name`
	rows, err := c.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("vertica users: %w", err)
	}
	defer rows.Close()

	var out []connectors.User
	for rows.Next() {
		var name string
		var locked bool
		if err := rows.Scan(&name, &locked); err != nil {
			return nil, err
		}
		out = append(out, connectors.User{
			Username: name,
			IsLocked: locked,
		})
	}
	return out, rows.Err()
}
