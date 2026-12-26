package oracle

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"

	_ "github.com/sijms/go-ora/v2"
)

// Connector implements the connectors.Connector interface for Oracle Database
type Connector struct {
	db *sql.DB
}

// NewConnector creates a new Oracle connector wrapping an existing db connection pool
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
		return domain.NewError(domain.ErrConnectivityError, "failed to ping oracle", err)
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

// DiscoverMetadata returns the Oracle version
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var version string
	err := c.db.QueryRowContext(ctx, "SELECT BANNER FROM V$VERSION WHERE ROWNUM = 1").Scan(&version)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query oracle version", err)
	}

	return &connectors.Metadata{
		Name:    "oracle",
		Version: version,
	}, nil
}

const oracleExcludedSystemSchemas = `'SYS', 'SYSTEM', 'OUTLN', 'DBSNMP', 'APPQOSSYS', 'AUDSYS', 'DBSFWUSER', 'DVSYS', 'GSMADMIN_INTERNAL', 'LBACSYS', 'OJVMSYS', 'OLAPSYS', 'ORDDATA', 'ORDSYS', 'MDSYS', 'CTXSYS', 'XDB', 'WMSYS', 'ANONYMOUS', 'DIP', 'GGSYS', 'REMOTE_SCHEDULER_AGENT', 'SYS$UMF', 'SYSBACKUP', 'SYSDG', 'SYSKM', 'SYSRAC', 'XS$NULL'`

func buildOwnerFilter(column string, scope connectors.ScopeFilter, useOracleMaintained bool) (string, []any, bool) {
	if scope.HasSchemas && len(scope.Schemas) > 0 {
		placeholders := make([]string, len(scope.Schemas))
		args := make([]any, len(scope.Schemas))
		for i, s := range scope.Schemas {
			placeholders[i] = fmt.Sprintf(":%d", i+1)
			args[i] = s
		}
		return fmt.Sprintf("%s IN (%s)", column, strings.Join(placeholders, ",")), args, true
	}

	if useOracleMaintained {
		return fmt.Sprintf("%s IN (SELECT USERNAME FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'N') AND %s NOT IN (%s)", column, column, oracleExcludedSystemSchemas), nil, false
	}
	return fmt.Sprintf("%s NOT IN (%s)", column, oracleExcludedSystemSchemas), nil, false
}

func isOracleMaintainedUnsupported(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToUpper(err.Error())
	return strings.Contains(msg, "ORA-00904") && strings.Contains(msg, "ORACLE_MAINTAINED")
}

func (c *Connector) queryWithOracleMaintainedFallback(
	ctx context.Context,
	scope connectors.ScopeFilter,
	buildQuery func(connectors.ScopeFilter, bool) (string, []any, bool),
) (*sql.Rows, error) {
	query, args, explicitScope := buildQuery(scope, true)
	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil && !explicitScope && isOracleMaintainedUnsupported(err) {
		query, args, _ = buildQuery(scope, false)
		rows, err = c.db.QueryContext(ctx, query, args...)
	}
	return rows, err
}

func buildStructuresQuery(scope connectors.ScopeFilter, useOracleMaintained bool) (string, []any, bool) {
	filter, args, explicitScope := buildOwnerFilter("table_schema", scope, useOracleMaintained)
	query := `
		SELECT table_catalog, table_schema, TABLE_NAME, table_type
		FROM (
			SELECT 'ORACLE' AS table_catalog, OWNER AS table_schema, TABLE_NAME, 'BASE TABLE' AS table_type
			FROM ALL_TABLES
			UNION ALL
			SELECT 'ORACLE' AS table_catalog, OWNER AS table_schema, VIEW_NAME AS TABLE_NAME, 'VIEW' AS table_type
			FROM ALL_VIEWS
		)
		WHERE ` + filter + `
		ORDER BY table_schema, TABLE_NAME`
	return query, args, explicitScope
}

// DiscoverStructures returns tables and views within the effective scope
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	rows, err := c.queryWithOracleMaintainedFallback(ctx, scope, buildStructuresQuery)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query oracle structures", err)
	}
	defer rows.Close()

	var structures []connectors.Structure
	for rows.Next() {
		var s connectors.Structure
		if err := rows.Scan(&s.Database, &s.Schema, &s.Name, &s.Type); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan oracle structure row", err)
		}
		if !scope.AllowsObject(s.Database, s.Schema, s.Name) {
			continue
		}
		structures = append(structures, s)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "oracle structure row iteration error", err)
	}

	return structures, nil
}

func buildFieldsQuery(scope connectors.ScopeFilter, useOracleMaintained bool) (string, []any, bool) {
	filter, args, explicitScope := buildOwnerFilter("c.OWNER", scope, useOracleMaintained)
	query := `
		SELECT 
			'ORACLE' AS table_catalog,
			c.OWNER,
			c.TABLE_NAME,
			c.COLUMN_NAME,
			c.DATA_TYPE,
			CASE WHEN pk.COLUMN_NAME IS NOT NULL THEN 1 ELSE 0 END AS is_pk,
			CASE WHEN fk.COLUMN_NAME IS NOT NULL THEN 1 ELSE 0 END AS is_fk,
			CASE WHEN c.NULLABLE = 'Y' THEN 1 ELSE 0 END AS is_nullable,
			c.DATA_DEFAULT,
			fk.R_TABLE_NAME AS ref_table,
			fk.R_COLUMN_NAME AS ref_column
		FROM ALL_TAB_COLS c
		LEFT JOIN (
			SELECT cc.OWNER, cc.TABLE_NAME, cc.COLUMN_NAME
			FROM ALL_CONSTRAINTS con
			JOIN ALL_CONS_COLUMNS cc ON con.CONSTRAINT_NAME = cc.CONSTRAINT_NAME AND con.OWNER = cc.OWNER
			WHERE con.CONSTRAINT_TYPE = 'P'
		) pk ON c.OWNER = pk.OWNER AND c.TABLE_NAME = pk.TABLE_NAME AND c.COLUMN_NAME = pk.COLUMN_NAME
		LEFT JOIN (
			SELECT cc.OWNER, cc.TABLE_NAME, cc.COLUMN_NAME, r_cc.TABLE_NAME AS R_TABLE_NAME, r_cc.COLUMN_NAME AS R_COLUMN_NAME
			FROM ALL_CONSTRAINTS con
			JOIN ALL_CONS_COLUMNS cc ON con.CONSTRAINT_NAME = cc.CONSTRAINT_NAME AND con.OWNER = cc.OWNER
			JOIN ALL_CONS_COLUMNS r_cc ON con.R_CONSTRAINT_NAME = r_cc.CONSTRAINT_NAME AND con.R_OWNER = r_cc.OWNER
			WHERE con.CONSTRAINT_TYPE = 'R'
		) fk ON c.OWNER = fk.OWNER AND c.TABLE_NAME = fk.TABLE_NAME AND c.COLUMN_NAME = fk.COLUMN_NAME
		WHERE ` + filter + `
		  AND c.HIDDEN_COLUMN = 'NO'
		ORDER BY c.OWNER, c.TABLE_NAME, c.COLUMN_ID`
	return query, args, explicitScope
}

// DiscoverFields returns columns within the effective scope
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	rows, err := c.queryWithOracleMaintainedFallback(ctx, scope, buildFieldsQuery)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query oracle fields", err)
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
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan oracle field row", err)
		}

		f.IsPK = (isPK == 1)
		f.IsFK = (isFK == 1)
		f.Nullable = (isNullable == 1)
		if colDefault.Valid {
			val := strings.TrimSpace(colDefault.String)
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
		return nil, domain.NewError(domain.ErrQueryError, "oracle field row iteration error", err)
	}

	return fields, nil
}

func buildStatisticsQuery(scope connectors.ScopeFilter, useOracleMaintained bool) (string, []any, bool) {
	filter, args, explicitScope := buildOwnerFilter("OWNER", scope, useOracleMaintained)
	query := `
		SELECT 
			'ORACLE' AS table_catalog,
			OWNER,
			TABLE_NAME,
			COALESCE(NUM_ROWS, 0) AS row_count,
			COALESCE(BLOCKS * 8192, 0) AS size_bytes
		FROM ALL_TABLES
		WHERE ` + filter + `
		ORDER BY OWNER, TABLE_NAME`
	return query, args, explicitScope
}

// DiscoverStatistics returns table row counts and size estimates
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	rows, err := c.queryWithOracleMaintainedFallback(ctx, scope, buildStatisticsQuery)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query oracle statistics", err)
	}
	defer rows.Close()

	var stats []connectors.Statistic
	for rows.Next() {
		var s connectors.Statistic
		if err := rows.Scan(&s.Database, &s.Schema, &s.Table, &s.RowCount, &s.Size); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan oracle statistic row", err)
		}
		if !scope.AllowsObject(s.Database, s.Schema, s.Table) {
			continue
		}
		stats = append(stats, s)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "oracle statistic row iteration error", err)
	}

	return stats, nil
}

// DiscoverUsers returns Oracle database schemas and users.
// It queries DBA_USERS first for full account status and expiration metadata,
// falling back automatically to ALL_USERS when the credential cannot access DBA_USERS.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.HasUsers && len(scope.Users) == 0 {
		return []connectors.User{}, nil
	}

	dbaQuery := `
		SELECT
			USERNAME,
			CASE WHEN ACCOUNT_STATUS LIKE '%LOCKED%' THEN 1 ELSE 0 END AS is_locked,
			CASE WHEN ACCOUNT_STATUS LIKE '%EXPIRED%' THEN 1 ELSE 0 END AS is_expired,
			CREATED,
			EXPIRY_DATE
		FROM DBA_USERS
		ORDER BY USERNAME`

	rows, err := c.db.QueryContext(ctx, dbaQuery)
	if err == nil {
		defer rows.Close()
		return scanOracleDBAUsers(rows, scope)
	}

	allUsersQuery := `
		SELECT
			USERNAME,
			CREATED
		FROM ALL_USERS
		ORDER BY USERNAME`

	fallbackRows, fallbackErr := c.db.QueryContext(ctx, allUsersQuery)
	if fallbackErr != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query oracle users", fallbackErr)
	}
	defer fallbackRows.Close()

	return scanOracleAllUsers(fallbackRows, scope)
}

func scanOracleDBAUsers(rows *sql.Rows, scope connectors.ScopeFilter) ([]connectors.User, error) {
	var users []connectors.User
	for rows.Next() {
		var u connectors.User
		var isLocked, isExpired int
		var created sql.NullTime
		var expiryDate sql.NullTime

		if err := rows.Scan(
			&u.Username,
			&isLocked,
			&isExpired,
			&created,
			&expiryDate,
		); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan oracle user row", err)
		}

		u.IsLocked = (isLocked == 1)
		u.IsExpired = (isExpired == 1)
		if created.Valid {
			t := created.Time
			u.CreationDate = &t
		}
		if expiryDate.Valid {
			t := expiryDate.Time
			u.ExpirationDate = &t
		}
		if !scope.AllowsUser(u.Username) {
			continue
		}
		users = append(users, u)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "oracle user row iteration error", err)
	}

	return users, nil
}

func scanOracleAllUsers(rows *sql.Rows, scope connectors.ScopeFilter) ([]connectors.User, error) {
	var users []connectors.User
	for rows.Next() {
		var u connectors.User
		var created sql.NullTime

		if err := rows.Scan(
			&u.Username,
			&created,
		); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan oracle user row", err)
		}

		if created.Valid {
			t := created.Time
			u.CreationDate = &t
		}
		if !scope.AllowsUser(u.Username) {
			continue
		}
		users = append(users, u)
	}

	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "oracle user row iteration error", err)
	}

	return users, nil
}
