package duckdb

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

// Config holds configuration for a read-only DuckDB file connector (via duckdb CLI -readonly -json).
type Config struct {
	TargetID string
	FilePath string
	Database string
}

type queryRunner interface {
	RunJSON(ctx context.Context, filePath, sqlQuery string) ([]byte, error)
}

type cliRunner struct{}

func (r *cliRunner) RunJSON(ctx context.Context, filePath, sqlQuery string) ([]byte, error) {
	bin, err := exec.LookPath("duckdb")
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, "duckdb CLI binary not found in PATH", nil)
	}
	cmd := exec.CommandContext(ctx, bin, "-readonly", "-json", filePath, sqlQuery)
	out, err := cmd.Output()
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "duckdb CLI query failed", nil)
	}
	return out, nil
}

// Connector implements connectors.Connector for DuckDB (Read-Only V1, pure Go without CGO).
type Connector struct {
	cfg    Config
	runner queryRunner
}

// NewConnector creates a new read-only DuckDB connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:    cfg,
		runner: &cliRunner{},
	}
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "memory"
}

func (c *Connector) queryJSON(ctx context.Context, sqlQuery string, dst any) error {
	if strings.TrimSpace(c.cfg.FilePath) == "" {
		return domain.NewError(domain.ErrConfigurationError, "duckdb requires spec_file path", nil)
	}
	raw, err := c.runner.RunJSON(ctx, c.cfg.FilePath, sqlQuery)
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return domain.NewError(domain.ErrQueryError, "invalid duckdb JSON output", nil)
	}
	return nil
}

// Connect verifies the DuckDB file exists and is queryable.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks DuckDB file readability and executes SELECT 1.
func (c *Connector) Ping(ctx context.Context) error {
	if strings.TrimSpace(c.cfg.FilePath) == "" {
		return domain.NewError(domain.ErrConfigurationError, "duckdb requires spec_file path", nil)
	}
	if _, err := os.Stat(c.cfg.FilePath); err != nil && c.runner != nil {
		// Only fail if using real cliRunner; mock runners in tests may use virtual paths.
		if _, isCLI := c.runner.(*cliRunner); isCLI {
			return domain.NewError(domain.ErrConnectivityError, "duckdb file not found", nil)
		}
	}
	var rows []map[string]any
	return c.queryJSON(ctx, "SELECT 1 AS ok", &rows)
}

// Close is a no-op for CLI-backed DuckDB queries.
func (c *Connector) Close() error {
	return nil
}

// DiscoverMetadata returns DuckDB engine version.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var rows []struct {
		Version string `json:"version"`
	}
	if err := c.queryJSON(ctx, "SELECT version() AS version", &rows); err != nil {
		return nil, err
	}
	ver := "unknown"
	if len(rows) > 0 && rows[0].Version != "" {
		ver = rows[0].Version
	}
	return &connectors.Metadata{
		Name:    "duckdb",
		Version: ver,
	}, nil
}

// DiscoverStructures returns tables and views from duckdb_tables() and duckdb_views().
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	var rows []struct {
		DatabaseName string `json:"database_name"`
		SchemaName   string `json:"schema_name"`
		TableName    string `json:"table_name"`
		TableType    string `json:"table_type"`
	}
	err := c.queryJSON(ctx, `
		SELECT database_name, schema_name, table_name, 'table' AS table_type
		FROM duckdb_tables()
		WHERE NOT internal
		UNION ALL
		SELECT database_name, schema_name, view_name AS table_name, 'view' AS table_type
		FROM duckdb_views()
		WHERE NOT internal
		ORDER BY database_name, schema_name, table_name
	`, &rows)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(rows))
	for _, r := range rows {
		dbName := r.DatabaseName
		if dbName == "" {
			dbName = c.normalizedDatabase()
		}
		if !filter.AllowsObject(dbName, r.SchemaName, r.TableName) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   r.SchemaName,
			Name:     r.TableName,
			Type:     r.TableType,
		})
	}
	return out, nil
}

// DiscoverFields returns column metadata from duckdb_columns().
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	var rows []struct {
		DatabaseName  string  `json:"database_name"`
		SchemaName    string  `json:"schema_name"`
		TableName     string  `json:"table_name"`
		ColumnName    string  `json:"column_name"`
		DataType      string  `json:"data_type"`
		IsNullable    bool    `json:"is_nullable"`
		ColumnDefault *string `json:"column_default"`
	}
	err := c.queryJSON(ctx, `
		SELECT database_name, schema_name, table_name, column_name, data_type, is_nullable, column_default
		FROM duckdb_columns()
		WHERE NOT internal
		ORDER BY database_name, schema_name, table_name, column_index
	`, &rows)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0, len(rows))
	for _, r := range rows {
		dbName := r.DatabaseName
		if dbName == "" {
			dbName = c.normalizedDatabase()
		}
		if !filter.AllowsObject(dbName, r.SchemaName, r.TableName) {
			continue
		}
		out = append(out, connectors.Field{
			Database:     dbName,
			Schema:       r.SchemaName,
			Table:        r.TableName,
			Name:         r.ColumnName,
			Type:         r.DataType,
			Nullable:     r.IsNullable,
			DefaultValue: r.ColumnDefault,
		})
	}
	return out, nil
}

// DiscoverStatistics returns estimated_size counts from duckdb_tables().
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	var rows []struct {
		DatabaseName  string `json:"database_name"`
		SchemaName    string `json:"schema_name"`
		TableName     string `json:"table_name"`
		EstimatedSize int64  `json:"estimated_size"`
	}
	err := c.queryJSON(ctx, `
		SELECT database_name, schema_name, table_name, estimated_size
		FROM duckdb_tables()
		WHERE NOT internal
		ORDER BY database_name, schema_name, table_name
	`, &rows)
	if err != nil {
		return nil, err
	}

	var fileSize int64
	if info, err := os.Stat(c.cfg.FilePath); err == nil {
		fileSize = info.Size()
	}

	out := make([]connectors.Statistic, 0, len(rows))
	for _, r := range rows {
		dbName := r.DatabaseName
		if dbName == "" {
			dbName = c.normalizedDatabase()
		}
		if !filter.AllowsObject(dbName, r.SchemaName, r.TableName) {
			continue
		}
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   r.SchemaName,
			Table:    r.TableName,
			RowCount: r.EstimatedSize,
			Size:     fileSize,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (DuckDB embedded files have no user management).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

var _ = fmt.Sprintf
