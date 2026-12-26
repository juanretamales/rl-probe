package sqlserver

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"

	_ "github.com/microsoft/go-mssqldb"
)

// Connector implements the connectors.Connector interface for Microsoft SQL Server
type Connector struct {
	db *sql.DB
}

// NewConnector creates a new SQL Server connector wrapping an existing db connection pool
func NewConnector(db *sql.DB) *Connector {
	return &Connector{
		db: db,
	}
}

// Connect establishes connection pool readiness
func (c *Connector) Connect(ctx context.Context) error {
	return nil
}

// Ping verifies the database connection
func (c *Connector) Ping(ctx context.Context) error {
	if err := c.db.PingContext(ctx); err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to ping sqlserver", err)
	}
	return nil
}

// Close terminates the database connection
func (c *Connector) Close() error {
	if c.db != nil {
		return c.db.Close()
	}
	return nil
}

// DiscoverMetadata returns the SQL Server version
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var version string
	err := c.db.QueryRowContext(ctx, "SELECT @@VERSION").Scan(&version)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query sqlserver version", err)
	}

	return &connectors.Metadata{
		Name:    "sqlserver",
		Version: version,
	}, nil
}

// DiscoverStructures returns tables and views within the effective scope
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	query := `
		SELECT DB_NAME() AS table_catalog, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE 
		FROM INFORMATION_SCHEMA.TABLES 
		WHERE TABLE_SCHEMA NOT IN ('sys', 'INFORMATION_SCHEMA')`

	var args []any
	if scope.HasSchemas && len(scope.Schemas) > 0 {
		placeholders := make([]string, len(scope.Schemas))
		for i, s := range scope.Schemas {
			placeholders[i] = fmt.Sprintf("@p%d", i+1)
			args = append(args, s)
		}
		query += fmt.Sprintf(" AND TABLE_SCHEMA IN (%s)", strings.Join(placeholders, ","))
	}
	query += " ORDER BY TABLE_SCHEMA, TABLE_NAME"

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query sqlserver structures", err)
	}
	defer rows.Close()

	var structures []connectors.Structure
	for rows.Next() {
		var s connectors.Structure
		if err := rows.Scan(&s.Database, &s.Schema, &s.Name, &s.Type); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan sqlserver structure row", err)
		}
		if !scope.AllowsObject(s.Database, s.Schema, s.Name) {
			continue
		}
		structures = append(structures, s)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "sqlserver structure row iteration error", err)
	}

	return structures, nil
}

// DiscoverFields returns columns within the effective scope
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	query := `
		SELECT 
			DB_NAME() AS table_catalog,
			c.TABLE_SCHEMA,
			c.TABLE_NAME,
			c.COLUMN_NAME,
			c.DATA_TYPE,
			CASE WHEN tc_pk.CONSTRAINT_TYPE = 'PRIMARY KEY' THEN 1 ELSE 0 END AS is_pk,
			CASE WHEN tc_fk.CONSTRAINT_TYPE = 'FOREIGN KEY' THEN 1 ELSE 0 END AS is_fk,
			CASE WHEN c.IS_NULLABLE = 'YES' THEN 1 ELSE 0 END AS is_nullable,
			c.COLUMN_DEFAULT,
			ccu.TABLE_NAME AS ref_table,
			ccu.COLUMN_NAME AS ref_column
		FROM INFORMATION_SCHEMA.COLUMNS c
		LEFT JOIN (
			SELECT kcu.TABLE_SCHEMA, kcu.TABLE_NAME, kcu.COLUMN_NAME, tc.CONSTRAINT_TYPE
			FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
			JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc 
				ON kcu.CONSTRAINT_NAME = tc.CONSTRAINT_NAME AND kcu.TABLE_SCHEMA = tc.TABLE_SCHEMA
			WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
		) tc_pk ON c.TABLE_SCHEMA = tc_pk.TABLE_SCHEMA AND c.TABLE_NAME = tc_pk.TABLE_NAME AND c.COLUMN_NAME = tc_pk.COLUMN_NAME
		LEFT JOIN (
			SELECT kcu.TABLE_SCHEMA, kcu.TABLE_NAME, kcu.COLUMN_NAME, tc.CONSTRAINT_TYPE, tc.CONSTRAINT_NAME
			FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
			JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc 
				ON kcu.CONSTRAINT_NAME = tc.CONSTRAINT_NAME AND kcu.TABLE_SCHEMA = tc.TABLE_SCHEMA
			WHERE tc.CONSTRAINT_TYPE = 'FOREIGN KEY'
		) tc_fk ON c.TABLE_SCHEMA = tc_fk.TABLE_SCHEMA AND c.TABLE_NAME = tc_fk.TABLE_NAME AND c.COLUMN_NAME = tc_fk.COLUMN_NAME
		LEFT JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ccu 
			ON tc_fk.CONSTRAINT_NAME = ccu.CONSTRAINT_NAME AND tc_fk.TABLE_SCHEMA = ccu.TABLE_SCHEMA
		WHERE c.TABLE_SCHEMA NOT IN ('sys', 'INFORMATION_SCHEMA')`

	var args []any
	if scope.HasSchemas && len(scope.Schemas) > 0 {
		placeholders := make([]string, len(scope.Schemas))
		for i, s := range scope.Schemas {
			placeholders[i] = fmt.Sprintf("@p%d", i+1)
			args = append(args, s)
		}
		query += fmt.Sprintf(" AND c.TABLE_SCHEMA IN (%s)", strings.Join(placeholders, ","))
	}
	query += " ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION"

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query sqlserver fields", err)
	}
	defer rows.Close()

	var fields []connectors.Field
	for rows.Next() {
		var f connectors.Field
		var isPK, isFK, isNullable int
		var colDefault sql.NullString
		var refTable sql.NullString
		var refCol sql.NullString

		if err := rows.Scan(
			&f.Database,
			&f.Schema,
			&f.Table,
			&f.Name,
			&f.Type,
			&isPK,
			&isFK,
			&isNullable,
			&colDefault,
			&refTable,
			&refCol,
		); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan sqlserver field row", err)
		}

		f.IsPK = (isPK == 1)
		f.IsFK = (isFK == 1)
		f.Nullable = (isNullable == 1)
		if colDefault.Valid {
			val := colDefault.String
			f.DefaultValue = &val
		}
		if refTable.Valid {
			rt := refTable.String
			f.ReferencedTable = &rt
		}
		if refCol.Valid {
			rc := refCol.String
			f.ReferencedColumn = &rc
		}
		if !scope.AllowsObject(f.Database, f.Schema, f.Table) {
			continue
		}
		fields = append(fields, f)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "sqlserver field row iteration error", err)
	}

	return fields, nil
}

// DiscoverStatistics returns table row counts and size estimates
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	query := `
		SELECT 
			DB_NAME() AS table_catalog,
			s.name AS table_schema,
			t.name AS table_name,
			SUM(p.rows) AS row_count,
			SUM(a.total_pages) * 8192 AS size_bytes
		FROM sys.tables t
		JOIN sys.schemas s ON t.schema_id = s.schema_id
		JOIN sys.indexes i ON t.object_id = i.object_id
		JOIN sys.partitions p ON i.object_id = p.object_id AND i.index_id = p.index_id
		JOIN sys.allocation_units a ON p.partition_id = a.container_id
		WHERE t.is_ms_shipped = 0 AND i.index_id <= 1`

	var args []any
	if scope.HasSchemas && len(scope.Schemas) > 0 {
		placeholders := make([]string, len(scope.Schemas))
		for i, s := range scope.Schemas {
			placeholders[i] = fmt.Sprintf("@p%d", i+1)
			args = append(args, s)
		}
		query += fmt.Sprintf(" AND s.name IN (%s)", strings.Join(placeholders, ","))
	}
	query += " GROUP BY s.name, t.name ORDER BY s.name, t.name"

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query sqlserver statistics", err)
	}
	defer rows.Close()

	var stats []connectors.Statistic
	for rows.Next() {
		var s connectors.Statistic
		if err := rows.Scan(&s.Database, &s.Schema, &s.Table, &s.RowCount, &s.Size); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan sqlserver statistic row", err)
		}
		if !scope.AllowsObject(s.Database, s.Schema, s.Table) {
			continue
		}
		stats = append(stats, s)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "sqlserver statistic row iteration error", err)
	}

	return stats, nil
}

// DiscoverUsers returns SQL Server database logins and principals
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.HasUsers && len(scope.Users) == 0 {
		return []connectors.User{}, nil
	}

	query := `
		SELECT 
			name,
			is_disabled,
			create_date
		FROM sys.server_principals
		WHERE type IN ('S', 'U', 'G') AND is_fixed_role = 0`

	rows, err := c.db.QueryContext(ctx, query)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query sqlserver users", err)
	}
	defer rows.Close()

	var users []connectors.User
	for rows.Next() {
		var u connectors.User
		var isDisabled bool
		var createDate sql.NullTime

		if err := rows.Scan(&u.Username, &isDisabled, &createDate); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan sqlserver user row", err)
		}

		u.IsLocked = isDisabled
		if createDate.Valid {
			u.CreationDate = &createDate.Time
		}
		if !scope.AllowsUser(u.Username) {
			continue
		}
		users = append(users, u)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "sqlserver user row iteration error", err)
	}

	return users, nil
}
