package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"

	_ "github.com/go-sql-driver/mysql"
)

// Connector implements the connectors.Connector interface for MySQL
type Connector struct {
	db *sql.DB
}

// NewConnector creates a new MySQL connector wrapping an existing db connection pool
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
		return domain.NewError(domain.ErrConnectivityError, "failed to ping mysql", err)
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

// DiscoverMetadata returns the MySQL version
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var version string
	err := c.db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query mysql version", err)
	}

	return &connectors.Metadata{
		Name:    "mysql",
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
		SELECT table_schema, table_schema, table_name, table_type, table_comment 
		FROM information_schema.tables 
		WHERE table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')`

	var args []any
	if scope.HasSchemas && len(scope.Schemas) > 0 {
		placeholders := make([]string, len(scope.Schemas))
		for i, s := range scope.Schemas {
			placeholders[i] = "?"
			args = append(args, s)
		}
		query += fmt.Sprintf(" AND table_schema IN (%s)", strings.Join(placeholders, ","))
	}
	query += " ORDER BY table_schema, table_name"

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query mysql structures", err)
	}
	defer rows.Close()

	var structures []connectors.Structure
	for rows.Next() {
		var s connectors.Structure
		var comment sql.NullString
		if err := rows.Scan(&s.Database, &s.Schema, &s.Name, &s.Type, &comment); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan mysql structure row", err)
		}
		if comment.Valid && comment.String != "" {
			c := comment.String
			s.Description = &c
		}
		if !scope.AllowsObject(s.Database, s.Schema, s.Name) {
			continue
		}
		structures = append(structures, s)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "mysql structure row iteration error", err)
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
			c.table_schema,
			c.table_schema,
			c.table_name,
			c.column_name,
			c.column_type,
			IF(c.column_key = 'PRI', 1, 0) AS is_pk,
			IF(kcu.referenced_table_name IS NOT NULL, 1, 0) AS is_fk,
			IF(c.is_nullable = 'YES', 1, 0) AS is_nullable,
			c.column_default,
			kcu.referenced_table_name,
			kcu.referenced_column_name,
			c.column_comment
		FROM information_schema.columns c
		LEFT JOIN information_schema.key_column_usage kcu
			ON c.table_schema = kcu.table_schema
		   AND c.table_name = kcu.table_name
		   AND c.column_name = kcu.column_name
		   AND kcu.referenced_table_name IS NOT NULL
		WHERE c.table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')`

	var args []any
	if scope.HasSchemas && len(scope.Schemas) > 0 {
		placeholders := make([]string, len(scope.Schemas))
		for i, s := range scope.Schemas {
			placeholders[i] = "?"
			args = append(args, s)
		}
		query += fmt.Sprintf(" AND c.table_schema IN (%s)", strings.Join(placeholders, ","))
	}
	query += " ORDER BY c.table_schema, c.table_name, c.ordinal_position"

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query mysql fields", err)
	}
	defer rows.Close()

	var fields []connectors.Field
	for rows.Next() {
		var f connectors.Field
		var isPK, isFK, isNullable int
		var colDefault sql.NullString
		var refTable sql.NullString
		var refCol sql.NullString
		var comment sql.NullString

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
			&comment,
		); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan mysql field row", err)
		}

		if comment.Valid && comment.String != "" {
			c := comment.String
			f.Description = &c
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
		return nil, domain.NewError(domain.ErrQueryError, "mysql field row iteration error", err)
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
			table_schema,
			table_schema,
			table_name,
			COALESCE(table_rows, 0),
			COALESCE(data_length + index_length, 0)
		FROM information_schema.tables
		WHERE table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
		  AND table_type = 'BASE TABLE'`

	var args []any
	if scope.HasSchemas && len(scope.Schemas) > 0 {
		placeholders := make([]string, len(scope.Schemas))
		for i, s := range scope.Schemas {
			placeholders[i] = "?"
			args = append(args, s)
		}
		query += fmt.Sprintf(" AND table_schema IN (%s)", strings.Join(placeholders, ","))
	}

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query mysql statistics", err)
	}
	defer rows.Close()

	var stats []connectors.Statistic
	for rows.Next() {
		var s connectors.Statistic
		if err := rows.Scan(&s.Database, &s.Schema, &s.Table, &s.RowCount, &s.Size); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan mysql statistic row", err)
		}
		if !scope.AllowsObject(s.Database, s.Schema, s.Table) {
			continue
		}
		stats = append(stats, s)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "mysql statistic row iteration error", err)
	}

	return stats, nil
}

// DiscoverUsers returns MySQL database users and accounts
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.HasUsers && len(scope.Users) == 0 {
		return []connectors.User{}, nil
	}

	query := `
		SELECT 
			CONCAT(user, '@', host) AS username,
			IF(account_locked = 'Y', 1, 0) AS is_locked,
			IF(password_expired = 'Y', 1, 0) AS is_expired,
			IF(authentication_string != '', 1, 0) AS has_password,
			max_connections
		FROM mysql.user`

	rows, err := c.db.QueryContext(ctx, query)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query mysql users", err)
	}
	defer rows.Close()

	var users []connectors.User
	for rows.Next() {
		var u connectors.User
		var isLocked, isExpired, hasPassword int

		if err := rows.Scan(
			&u.Username,
			&isLocked,
			&isExpired,
			&hasPassword,
			&u.ConnectionLimit,
		); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan mysql user row", err)
		}

		u.IsLocked = (isLocked == 1)
		u.IsExpired = (isExpired == 1)
		u.HasPassword = (hasPassword == 1)
		if !scope.AllowsUser(u.Username) {
			continue
		}
		users = append(users, u)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "mysql user row iteration error", err)
	}

	return users, nil
}
