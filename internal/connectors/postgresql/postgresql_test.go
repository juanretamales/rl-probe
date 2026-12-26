package postgresql_test

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"rl-probe/internal/connectors/postgresql"
	"rl-probe/internal/domain"
)

func TestPostgres_Ping(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectPing().WillReturnError(nil)

	connector := postgresql.NewConnector(db)
	err = connector.Ping(context.Background())
	if err != nil {
		t.Fatalf("expected no error on ping, got %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestPostgres_PingError(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectPing().WillReturnError(errors.New("connection refused"))

	connector := postgresql.NewConnector(db)
	err = connector.Ping(context.Background())
	if err == nil {
		t.Fatal("expected error on ping, got nil")
	}

	probeErr, ok := err.(*domain.ProbeError)
	if !ok || probeErr.Code != domain.ErrConnectivityError {
		t.Errorf("expected CONNECTIVITY_ERROR, got %v", err)
	}
}

func TestPostgres_DiscoverMetadata(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"version"}).AddRow("PostgreSQL 15.3")
	mock.ExpectQuery("SELECT version()").WillReturnRows(rows)

	connector := postgresql.NewConnector(db)
	meta, err := connector.DiscoverMetadata(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if meta.Version != "PostgreSQL 15.3" {
		t.Errorf("expected PostgreSQL 15.3, got %s", meta.Version)
	}
	if meta.Name != "postgresql" {
		t.Errorf("expected postgresql, got %s", meta.Name)
	}
}

func TestPostgres_DiscoverStructures_Restricted(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	// Since we mock, we check that the SQL query includes our schemas
	// We expect the query to filter by the provided schemas.
	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "table_type", "description"}).
		AddRow("mockdb", "public", "users", "BASE TABLE", nil).
		AddRow("mockdb", "public", "orders", "BASE TABLE", "Tabla de pedidos")

	mock.ExpectQuery(`SELECT\s+t\.table_catalog,\s+t\.table_schema,\s+t\.table_name,\s+t\.table_type,\s+obj_description`).
		WithArgs("{public,reports}").
		WillReturnRows(rows)

	connector := postgresql.NewConnector(db)
	
	scope := map[string]any{
		"schemas": []string{"public", "reports"},
	}

	structures, err := connector.DiscoverStructures(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(structures) != 2 {
		t.Errorf("expected 2 structures, got %d", len(structures))
	}
	
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestPostgres_DiscoverFields_Restricted(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "column_name", "data_type", "is_pk", "is_fk", "is_nullable", "column_default", "ref_table", "ref_col", "description"}).
		AddRow("mockdb", "public", "users", "id", "integer", true, false, "NO", nil, nil, nil, "ID principal").
		AddRow("mockdb", "public", "users", "name", "character varying", false, false, "YES", "''", nil, nil, nil).
		AddRow("mockdb", "public", "users", "role_id", "integer", false, true, "YES", nil, "roles", "id", "Rol asignado")

	mock.ExpectQuery(`SELECT\s+c\.table_catalog,\s+c\.table_schema,\s+c\.table_name,\s+c\.column_name,`).
		WithArgs("{public}").
		WillReturnRows(rows)

	connector := postgresql.NewConnector(db)
	
	scope := map[string]any{
		"schemas": []string{"public"},
	}

	fields, err := connector.DiscoverFields(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(fields) != 3 {
		t.Errorf("expected 3 fields, got %d", len(fields))
	}
	
	if fields[2].ReferencedTable == nil || *fields[2].ReferencedTable != "roles" {
		t.Errorf("expected FK referenced table roles")
	}
	if fields[2].ReferencedColumn == nil || *fields[2].ReferencedColumn != "id" {
		t.Errorf("expected FK referenced column id")
	}
	
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestPostgres_DiscoverStatistics(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "row_count", "size_bytes"}).
		AddRow("mockdb", "public", "users", 1000, 8192).
		AddRow("mockdb", "public", "orders", 5000, 16384)

	mock.ExpectQuery(`SELECT current_database\(\) AS table_catalog, n\.nspname AS table_schema, c\.relname AS table_name, COALESCE\(c\.reltuples::bigint, 0\) AS row_count, COALESCE\(pg_total_relation_size\(c\.oid\), 0\) AS size_bytes FROM pg_class c JOIN pg_namespace n ON n\.oid = c\.relnamespace WHERE c\.relkind IN \('r', 'p'\) AND n\.nspname = ANY\(\$1\)`).
		WithArgs("{public}").
		WillReturnRows(rows)

	connector := postgresql.NewConnector(db)

	scope := map[string]any{
		"schemas": []string{"public"},
	}

	stats, err := connector.DiscoverStatistics(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(stats) != 2 {
		t.Errorf("expected 2 stats, got %d", len(stats))
	}
	if stats[0].RowCount != 1000 || stats[0].Size != 8192 {
		t.Errorf("expected 1000 rows and 8192 bytes, got %d and %d", stats[0].RowCount, stats[0].Size)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestPostgres_DiscoverStructures_ExcludesSystemSchemas(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "table_type", "description"}).
		AddRow("pagila", "public", "film", "BASE TABLE", nil).
		AddRow("pagila", "public", "film_list", "VIEW", nil)

	mock.ExpectQuery(`WHERE t\.table_schema NOT IN \('pg_catalog', 'information_schema'\) AND t\.table_schema NOT LIKE 'pg_toast%' AND t\.table_schema NOT LIKE 'pg_temp%'`).
		WillReturnRows(rows)

	connector := postgresql.NewConnector(db)
	structures, err := connector.DiscoverStructures(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(structures) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structures))
	}
	if structures[1].Type != "VIEW" {
		t.Errorf("expected VIEW type for film_list, got %s", structures[1].Type)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestPostgres_DiscoverFields_CatalogConstraintsAndSystemExclusion(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "column_name", "data_type", "is_pk", "is_fk", "is_nullable", "column_default", "ref_table", "ref_col", "description"}).
		AddRow("pagila", "public", "actor", "actor_id", "integer", true, false, "NO", "nextval('actor_actor_id_seq'::regclass)", nil, nil, nil).
		AddRow("pagila", "public", "film_actor", "actor_id", "smallint", true, true, "NO", nil, "actor", "actor_id", nil).
		AddRow("pagila", "public", "film", "language_id", "smallint", false, true, "NO", nil, "language", "language_id", nil)

	mock.ExpectQuery(`FROM information_schema\.columns c[\s\S]*FROM pg_constraint con[\s\S]*WHERE c\.table_schema NOT IN \('pg_catalog', 'information_schema'\) AND c\.table_schema NOT LIKE 'pg_toast%' AND c\.table_schema NOT LIKE 'pg_temp%'`).
		WillReturnRows(rows)

	connector := postgresql.NewConnector(db)
	fields, err := connector.DiscoverFields(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(fields) != 3 {
		t.Fatalf("expected 3 fields, got %d", len(fields))
	}
	if !fields[0].IsPK || fields[0].IsFK {
		t.Errorf("expected actor.actor_id to be PK only, got pk=%v fk=%v", fields[0].IsPK, fields[0].IsFK)
	}
	if !fields[1].IsPK || !fields[1].IsFK {
		t.Errorf("expected film_actor.actor_id to be both PK and FK, got pk=%v fk=%v", fields[1].IsPK, fields[1].IsFK)
	}
	if fields[1].ReferencedTable == nil || *fields[1].ReferencedTable != "actor" {
		t.Errorf("expected film_actor.actor_id referenced table actor, got %v", fields[1].ReferencedTable)
	}
	if fields[1].ReferencedColumn == nil || *fields[1].ReferencedColumn != "actor_id" {
		t.Errorf("expected film_actor.actor_id referenced column actor_id, got %v", fields[1].ReferencedColumn)
	}
	if fields[2].IsPK || !fields[2].IsFK || fields[2].ReferencedTable == nil || *fields[2].ReferencedTable != "language" {
		t.Errorf("unexpected FK metadata for film.language_id: %+v", fields[2])
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestPostgres_DiscoverStatistics_ExcludesSystemSchemas(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "row_count", "size_bytes"}).
		AddRow("pagila", "public", "film", 1000, 49152)

	mock.ExpectQuery(`WHERE c\.relkind IN \('r', 'p'\) AND n\.nspname NOT IN \('pg_catalog', 'information_schema'\) AND n\.nspname NOT LIKE 'pg_toast%' AND n\.nspname NOT LIKE 'pg_temp%'`).
		WillReturnRows(rows)

	connector := postgresql.NewConnector(db)
	stats, err := connector.DiscoverStatistics(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(stats) != 1 || stats[0].Table != "film" {
		t.Errorf("unexpected stats: %+v", stats)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}


func TestPostgres_DiscoverFields_PgVector(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "column_name", "data_type", "is_pk", "is_fk", "is_nullable", "column_default", "ref_table", "ref_col", "description"}).
		AddRow("aidb", "public", "document_chunks", "id", "bigint", true, false, "NO", nil, nil, nil, nil).
		AddRow("aidb", "public", "document_chunks", "embedding", "vector(1536)", false, false, "NO", nil, nil, nil, "OpenAI ada-002 embedding").
		AddRow("aidb", "public", "document_chunks", "embedding_half", "extensions.halfvec(768)", false, false, "YES", nil, nil, nil, nil)

	mock.ExpectQuery(`SELECT\s+c\.table_catalog,\s+c\.table_schema,\s+c\.table_name,\s+c\.column_name,[\s\S]*format_type\(a\.atttypid, a\.atttypmod\)`).
		WithArgs("{public}").
		WillReturnRows(rows)

	connector := postgresql.NewConnector(db)
	fields, err := connector.DiscoverFields(context.Background(), map[string]any{
		"schemas": []string{"public"},
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(fields) != 3 {
		t.Fatalf("expected 3 fields, got %d", len(fields))
	}
	if fields[1].Type != "vector(1536)" {
		t.Errorf("expected vector(1536), got %q", fields[1].Type)
	}
	if fields[2].Type != "halfvec(768)" {
		t.Errorf("expected normalized halfvec(768), got %q", fields[2].Type)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}
