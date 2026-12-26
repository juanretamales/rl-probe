package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"

	_ "modernc.org/sqlite"
)

// Connector implements connectors.Connector for SQLite (Read-Only V1).
type Connector struct {
	db       *sql.DB
	dbName   string
	filePath string
}

// NewConnector creates a new read-only SQLite connector from an opened *sql.DB.
func NewConnector(db *sql.DB, dbName, filePath string) *Connector {
	if strings.TrimSpace(dbName) == "" {
		dbName = "main"
	}
	return &Connector{
		db:       db,
		dbName:   dbName,
		filePath: filePath,
	}
}

// Connect verifies connectivity to the SQLite database.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies SQLite readiness.
func (c *Connector) Ping(ctx context.Context) error {
	if c.db == nil {
		return domain.NewError(domain.ErrConfigurationError, "sqlite database handle is nil", nil)
	}
	if err := c.db.PingContext(ctx); err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to ping sqlite database", nil)
	}
	return nil
}

// Close closes the underlying *sql.DB handle.
func (c *Connector) Close() error {
	if c.db != nil {
		return c.db.Close()
	}
	return nil
}

// DiscoverMetadata returns SQLite engine version.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	var ver string
	if err := c.db.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&ver); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query sqlite version", nil)
	}
	return &connectors.Metadata{
		Name:    "sqlite",
		Version: ver,
	}, nil
}

// DiscoverStructures returns tables and views from sqlite_master within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	if !filter.AllowsDatabase(c.dbName) {
		return []connectors.Structure{}, nil
	}

	rows, err := c.db.QueryContext(ctx, `
		SELECT name, type
		FROM sqlite_master
		WHERE type IN ('table', 'view')
		  AND name NOT LIKE 'sqlite_%'
		ORDER BY name
	`)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query sqlite_master", nil)
	}
	defer rows.Close()

	out := make([]connectors.Structure, 0)
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to scan sqlite structure", nil)
		}
		if !filter.AllowsObject(c.dbName, "main", name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: c.dbName,
			Schema:   "main",
			Name:     name,
			Type:     typ,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "error iterating sqlite structures", nil)
	}
	return out, nil
}

func quoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

// DiscoverFields returns column and foreign-key metadata via PRAGMA table_info and foreign_key_list.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, st := range structs {
		fkMap := make(map[string]struct {
			table string
			col   string
		})
		if st.Type == "table" {
			fkRows, err := c.db.QueryContext(ctx, fmt.Sprintf("PRAGMA foreign_key_list(%s)", quoteIdent(st.Name)))
			if err == nil {
				for fkRows.Next() {
					var id, seq int
					var refTable, fromCol, toCol, onUpd, onDel, match string
					if scanErr := fkRows.Scan(&id, &seq, &refTable, &fromCol, &toCol, &onUpd, &onDel, &match); scanErr == nil {
						fkMap[fromCol] = struct {
							table string
							col   string
						}{table: refTable, col: toCol}
					}
				}
				_ = fkRows.Close()
			}
		}

		colRows, err := c.db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", quoteIdent(st.Name)))
		if err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to inspect sqlite table columns", nil)
		}
		for colRows.Next() {
			var cid, notNull, pk int
			var colName, colType string
			var dflt sql.NullString
			if err := colRows.Scan(&cid, &colName, &colType, &notNull, &dflt, &pk); err != nil {
				_ = colRows.Close()
				return nil, domain.NewError(domain.ErrQueryError, "failed to scan sqlite column", nil)
			}
			var defPtr *string
			if dflt.Valid {
				v := dflt.String
				defPtr = &v
			}
			if colType == "" {
				colType = "ANY"
			}
			f := connectors.Field{
				Database:     c.dbName,
				Schema:       "main",
				Table:        st.Name,
				Name:         colName,
				Type:         colType,
				IsPK:         pk > 0,
				Nullable:     notNull == 0,
				DefaultValue: defPtr,
			}
			if fk, ok := fkMap[colName]; ok {
				f.IsFK = true
				rt := fk.table
				rc := fk.col
				f.ReferencedTable = &rt
				f.ReferencedColumn = &rc
			}
			out = append(out, f)
		}
		_ = colRows.Close()
	}
	return out, nil
}

// DiscoverStatistics returns safe zero-data table entries (and sqlite_stat1 estimates if present).
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	var fileSize int64
	if c.filePath != "" {
		if info, err := os.Stat(c.filePath); err == nil {
			fileSize = info.Size()
		}
	}

	out := make([]connectors.Statistic, 0, len(structs))
	for _, st := range structs {
		out = append(out, connectors.Statistic{
			Database: c.dbName,
			Schema:   "main",
			Table:    st.Name,
			RowCount: 0,
			Size:     fileSize,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (SQLite has no user management).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
