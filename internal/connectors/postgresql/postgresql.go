package postgresql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
	_ "github.com/lib/pq"
)

// Connector implements the connectors.Connector interface for PostgreSQL
type Connector struct {
	db *sql.DB
}

// NewConnector creates a new PostgreSQL connector wrapping an existing db connection
func NewConnector(db *sql.DB) *Connector {
	return &Connector{
		db: db,
	}
}

// Connect establishes the database connection.
// For testing purposes, we allow injecting a db via NewConnector, but this method
// would initialize it from config in a real execution.
func (c *Connector) Connect(ctx context.Context) error {
	// Not fully implemented for the mock test version.
	// Normally: sql.Open("postgres", connStr)
	return nil
}

// Ping verifies the database connection
func (c *Connector) Ping(ctx context.Context) error {
	if err := c.db.PingContext(ctx); err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to ping postgres", err)
	}
	return nil
}

// Close terminates the database connection
func (c *Connector) Close() error {
	return c.db.Close()
}

// DiscoverMetadata returns the PostgreSQL version
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var version string
	err := c.db.QueryRowContext(ctx, "SELECT version()").Scan(&version)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query postgres version", err)
	}

	return &connectors.Metadata{
		Name:    "postgresql",
		Version: version,
	}, nil
}

func buildSchemaFilter(column string, scope connectors.ScopeFilter) (string, []any) {
	if scope.HasSchemas && len(scope.Schemas) > 0 {
		// Use ANY($1) with a string formatted as a postgres array literal.
		pgArray := "{" + strings.Join(scope.Schemas, ",") + "}"
		return column + " = ANY($1)", []any{pgArray}
	}
	return fmt.Sprintf(
		"%s NOT IN ('pg_catalog', 'information_schema') AND %s NOT LIKE 'pg_toast%%' AND %s NOT LIKE 'pg_temp%%'",
		column, column, column,
	), nil
}

// DiscoverStructures returns tables and views within the effective scope
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	filter, args := buildSchemaFilter("t.table_schema", scope)
	query := `
		SELECT 
			t.table_catalog, 
			t.table_schema, 
			t.table_name, 
			t.table_type,
			obj_description(c.oid, 'pg_class') as description
		FROM information_schema.tables t
		LEFT JOIN pg_namespace n ON n.nspname = t.table_schema
		LEFT JOIN pg_class c ON c.relname = t.table_name AND c.relnamespace = n.oid
		WHERE ` + filter

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query structures", err)
	}
	defer rows.Close()

	var structures []connectors.Structure
	for rows.Next() {
		var s connectors.Structure
		var desc sql.NullString
		if err := rows.Scan(&s.Database, &s.Schema, &s.Name, &s.Type, &desc); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan structure row", err)
		}
		if desc.Valid && desc.String != "" {
			val := desc.String
			s.Description = &val
		}
		if !scope.AllowsObject(s.Database, s.Schema, s.Name) {
			continue
		}
		structures = append(structures, s)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "row iteration error", err)
	}

	return structures, nil
}

// DiscoverFields returns columns within the effective scope.
// Uses pg_catalog (pg_constraint / pg_attribute) instead of information_schema constraint views
// so that PK/FK metadata is visible to read-only roles with SELECT-only privileges.
// Also resolves pgvector extension types (vector(N), halfvec(N), sparsevec(N)) via format_type
// instead of reporting opaque "USER-DEFINED".
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	filter, args := buildSchemaFilter("c.table_schema", scope)
	query := `
		SELECT 
			c.table_catalog, 
			c.table_schema, 
			c.table_name, 
			c.column_name, 
			CASE
				WHEN c.data_type = 'USER-DEFINED' AND c.udt_name IN ('vector', 'halfvec', 'sparsevec')
					THEN COALESCE(NULLIF(format_type(a.atttypid, a.atttypmod), ''), c.udt_name)
				ELSE c.data_type
			END as data_type,
			COALESCE(cons.is_pk, false) as is_pk,
			COALESCE(cons.is_fk, false) as is_fk,
			c.is_nullable,
			c.column_default,
			cons.ref_table,
			cons.ref_col,
			col_description(pgc.oid, COALESCE(a.attnum, c.ordinal_position::int)) as description
		FROM information_schema.columns c
		LEFT JOIN pg_namespace n ON n.nspname = c.table_schema
		LEFT JOIN pg_class pgc ON pgc.relname = c.table_name AND pgc.relnamespace = n.oid
		LEFT JOIN pg_attribute a
			ON a.attrelid = pgc.oid
		   AND a.attname = c.column_name
		   AND a.attnum > 0
		   AND NOT a.attisdropped
		LEFT JOIN LATERAL (
			SELECT
				bool_or(con.contype = 'p') AS is_pk,
				bool_or(con.contype = 'f') AS is_fk,
				MAX(ref_cls.relname) FILTER (WHERE con.contype = 'f') AS ref_table,
				MAX(ref_att.attname) FILTER (WHERE con.contype = 'f') AS ref_col
			FROM pg_constraint con
			LEFT JOIN pg_class ref_cls
				ON ref_cls.oid = con.confrelid
			   AND con.contype = 'f'
			LEFT JOIN pg_attribute ref_att
				ON ref_att.attrelid = con.confrelid
			   AND ref_att.attnum = (SELECT con.confkey[i] FROM generate_subscripts(con.conkey, 1) AS i WHERE con.conkey[i] = a.attnum LIMIT 1)
			   AND con.contype = 'f'
			WHERE con.conrelid = pgc.oid
			  AND con.contype IN ('p', 'f')
			  AND a.attnum = ANY(con.conkey)
		) cons ON true
		WHERE ` + filter + `
		ORDER BY c.table_catalog, c.table_schema, c.table_name, c.ordinal_position`

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query fields", err)
	}
	defer rows.Close()

	var fields []connectors.Field
	for rows.Next() {
		var f connectors.Field
		var isNullableStr string
		var colDefault sql.NullString
		var refTable sql.NullString
		var refCol sql.NullString
		var desc sql.NullString
		
		if err := rows.Scan(&f.Database, &f.Schema, &f.Table, &f.Name, &f.Type, &f.IsPK, &f.IsFK, &isNullableStr, &colDefault, &refTable, &refCol, &desc); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan field row", err)
		}
		f.Type = normalizePgVectorType(f.Type)
		f.Nullable = (isNullableStr == "YES")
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
		if desc.Valid && desc.String != "" {
			d := desc.String
			f.Description = &d
		}
		if !scope.AllowsObject(f.Database, f.Schema, f.Table) {
			continue
		}
		fields = append(fields, f)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "field row iteration error", err)
	}

	return fields, nil
}

// DiscoverStatistics returns table row counts and size estimates
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	filter, args := buildSchemaFilter("n.nspname", scope)
	query := `
		SELECT
			current_database() AS table_catalog,
			n.nspname AS table_schema,
			c.relname AS table_name,
			COALESCE(c.reltuples::bigint, 0) AS row_count,
			COALESCE(pg_total_relation_size(c.oid), 0) AS size_bytes
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind IN ('r', 'p') AND ` + filter

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil && strings.Contains(err.Error(), "pg_total_relation_size") {
		fallbackQuery := `
		SELECT
			current_database() AS table_catalog,
			n.nspname AS table_schema,
			c.relname AS table_name,
			COALESCE(c.reltuples::bigint, 0) AS row_count,
			0::bigint AS size_bytes
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind IN ('r', 'p') AND ` + filter
		rows, err = c.db.QueryContext(ctx, fallbackQuery, args...)
	}
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query statistics", err)
	}
	defer rows.Close()

	var stats []connectors.Statistic
	for rows.Next() {
		var s connectors.Statistic
		if err := rows.Scan(&s.Database, &s.Schema, &s.Table, &s.RowCount, &s.Size); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan statistic row", err)
		}
		if !scope.AllowsObject(s.Database, s.Schema, s.Table) {
			continue
		}
		stats = append(stats, s)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "statistic row iteration error", err)
	}

	return stats, nil
}

// DiscoverUsers returns users and their general permissions
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.HasUsers && len(scope.Users) == 0 {
		return []connectors.User{}, nil
	}

	query := `
		SELECT 
			rolname as username,
			rolvaliduntil IS NOT NULL AND rolvaliduntil < NOW() AS is_expired,
			NOT rolcanlogin AS is_locked,
			shobj_description(oid, 'pg_authid') AS description,
			rolpassword IS NOT NULL AS has_password,
			rolinherit AS inherits,
			rolconnlimit AS connection_limit,
			rolsuper,
			rolcreatedb,
			rolcreaterole,
			rolreplication,
			rolbypassrls,
			rolvaliduntil
		FROM pg_roles
	`

	rows, err := c.db.QueryContext(ctx, query)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query users", err)
	}
	defer rows.Close()

	var users []connectors.User
	for rows.Next() {
		var u connectors.User
		var isSuper, isCreateDB, isCreateRole, isRepl, isBypassRLS bool
		var validUntil sql.NullTime
		var description sql.NullString
		
		if err := rows.Scan(
			&u.Username, 
			&u.IsExpired, 
			&u.IsLocked, 
			&description,
			&u.HasPassword,
			&u.Inherits,
			&u.ConnectionLimit,
			&isSuper, 
			&isCreateDB, 
			&isCreateRole, 
			&isRepl, 
			&isBypassRLS, 
			&validUntil,
		); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan user row", err)
		}
		
		if description.Valid {
			val := description.String
			u.Description = &val
		}
		
		if validUntil.Valid {
			u.ExpirationDate = &validUntil.Time
		}
		
		var perms []string
		if isSuper { perms = append(perms, "SUPERUSER") }
		if isCreateDB { perms = append(perms, "CREATEDB") }
		if isCreateRole { perms = append(perms, "CREATEROLE") }
		if isRepl { perms = append(perms, "REPLICATION") }
		if isBypassRLS { perms = append(perms, "BYPASSRLS") }
		
		u.Permissions = perms
		u.Grants = append([]string{}, perms...)
		if u.IsLocked {
			u.Roles = []string{"role_group"}
		} else {
			u.Roles = []string{"login_role"}
		}
		if !scope.AllowsUser(u.Username) {
			continue
		}
		users = append(users, u)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "user row iteration error", err)
	}

	return users, nil
}

// normalizePgVectorType strips an optional schema prefix (e.g. "extensions.vector(1536)" -> "vector(1536)")
// returned by format_type when the pgvector extension is installed outside the search_path.
func normalizePgVectorType(dataType string) string {
	trimmed := strings.TrimSpace(dataType)
	for _, base := range []string{"vector", "halfvec", "sparsevec"} {
		if trimmed == base || strings.HasPrefix(trimmed, base+"(") {
			return trimmed
		}
		if idx := strings.LastIndex(trimmed, "."+base); idx != -1 {
			suffix := trimmed[idx+1:]
			if suffix == base || strings.HasPrefix(suffix, base+"(") {
				return suffix
			}
		}
	}
	return trimmed
}
