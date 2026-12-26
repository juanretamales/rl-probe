package ducklake

import (
	"context"
	"database/sql"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"

	_ "github.com/lib/pq"
	_ "modernc.org/sqlite"
)

// Connector implements connectors.Connector for DuckLake catalog metadata stores
// backed by SQLite (.ducklake) or PostgreSQL (Read-Only V1).
type Connector struct {
	db     *sql.DB
	dbName string
}

// NewConnector creates a read-only DuckLake connector from an opened *sql.DB catalog handle.
func NewConnector(db *sql.DB, dbName string) *Connector {
	if strings.TrimSpace(dbName) == "" {
		dbName = "ducklake"
	}
	return &Connector{db: db, dbName: dbName}
}

// Connect verifies connectivity to the DuckLake metadata catalog.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks DuckLake catalog readiness.
func (c *Connector) Ping(ctx context.Context) error {
	if c.db == nil {
		return domain.NewError(domain.ErrConfigurationError, "ducklake catalog handle is nil", nil)
	}
	if err := c.db.PingContext(ctx); err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to ping ducklake catalog", nil)
	}
	return nil
}

// Close closes the underlying catalog *sql.DB handle.
func (c *Connector) Close() error {
	if c.db != nil {
		return c.db.Close()
	}
	return nil
}

// DiscoverMetadata reads DuckLake format version from ducklake_metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	ver := "0.1"
	var v string
	if err := c.db.QueryRowContext(ctx, "SELECT value FROM ducklake_metadata WHERE key = 'version' LIMIT 1").Scan(&v); err == nil && v != "" {
		ver = v
	}
	return &connectors.Metadata{
		Name:    "ducklake",
		Version: ver,
	}, nil
}

// DiscoverStructures returns active DuckLake tables (end_snapshot IS NULL) within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	if !filter.AllowsDatabase(c.dbName) {
		return []connectors.Structure{}, nil
	}

	rows, err := c.db.QueryContext(ctx, `
		SELECT s.schema_name, t.table_name
		FROM ducklake_table t
		JOIN ducklake_schema s ON t.schema_id = s.schema_id
		WHERE t.end_snapshot IS NULL
		  AND s.end_snapshot IS NULL
		ORDER BY s.schema_name, t.table_name
	`)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query ducklake tables", nil)
	}
	defer rows.Close()

	out := make([]connectors.Structure, 0)
	for rows.Next() {
		var schemaName, tableName string
		if err := rows.Scan(&schemaName, &tableName); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan ducklake table", nil)
		}
		if !filter.AllowsObject(c.dbName, schemaName, tableName) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: c.dbName,
			Schema:   schemaName,
			Name:     tableName,
			Type:     "ducklake_table",
		})
	}
	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "error iterating ducklake tables", nil)
	}
	return out, nil
}

// DiscoverFields returns active DuckLake column definitions within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	if !filter.AllowsDatabase(c.dbName) {
		return []connectors.Field{}, nil
	}

	rows, err := c.db.QueryContext(ctx, `
		SELECT s.schema_name, t.table_name, c.column_name, c.column_type, COALESCE(c.nulls_allowed, 1)
		FROM ducklake_column c
		JOIN ducklake_table t ON c.table_id = t.table_id
		JOIN ducklake_schema s ON t.schema_id = s.schema_id
		WHERE c.end_snapshot IS NULL
		  AND t.end_snapshot IS NULL
		  AND s.end_snapshot IS NULL
		ORDER BY s.schema_name, t.table_name, c.column_id
	`)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query ducklake columns", nil)
	}
	defer rows.Close()

	out := make([]connectors.Field, 0)
	for rows.Next() {
		var schemaName, tableName, colName, colType string
		var nullsAllowed bool
		if err := rows.Scan(&schemaName, &tableName, &colName, &colType, &nullsAllowed); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan ducklake column", nil)
		}
		if !filter.AllowsObject(c.dbName, schemaName, tableName) {
			continue
		}
		out = append(out, connectors.Field{
			Database: c.dbName,
			Schema:   schemaName,
			Table:    tableName,
			Name:     colName,
			Type:     colType,
			Nullable: nullsAllowed,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "error iterating ducklake columns", nil)
	}
	return out, nil
}

// DiscoverStatistics returns record counts and file byte sizes from ducklake_table_stats.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	if !filter.AllowsDatabase(c.dbName) {
		return []connectors.Statistic{}, nil
	}

	rows, err := c.db.QueryContext(ctx, `
		SELECT s.schema_name, t.table_name, COALESCE(st.record_count, 0), COALESCE(st.file_size_bytes, 0)
		FROM ducklake_table t
		JOIN ducklake_schema s ON t.schema_id = s.schema_id
		LEFT JOIN ducklake_table_stats st ON t.table_id = st.table_id
		WHERE t.end_snapshot IS NULL
		  AND s.end_snapshot IS NULL
		ORDER BY s.schema_name, t.table_name
	`)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query ducklake stats", nil)
	}
	defer rows.Close()

	out := make([]connectors.Statistic, 0)
	for rows.Next() {
		var schemaName, tableName string
		var recCount, fileBytes int64
		if err := rows.Scan(&schemaName, &tableName, &recCount, &fileBytes); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan ducklake stats", nil)
		}
		if !filter.AllowsObject(c.dbName, schemaName, tableName) {
			continue
		}
		out = append(out, connectors.Statistic{
			Database: c.dbName,
			Schema:   schemaName,
			Table:    tableName,
			RowCount: recCount,
			Size:     fileBytes,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (DuckLake catalog metadata does not manage engine users).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
