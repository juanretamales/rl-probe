package sqlserver_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"rl-probe/internal/connectors/sqlserver"
	"rl-probe/internal/domain"
)

func TestSQLServer_Ping(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectPing().WillReturnError(nil)

	c := sqlserver.NewConnector(db)
	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("expected no error on ping, got %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestSQLServer_PingError(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectPing().WillReturnError(errors.New("network error"))

	c := sqlserver.NewConnector(db)
	err = c.Ping(context.Background())
	if err == nil {
		t.Fatal("expected error on ping, got nil")
	}

	probeErr, ok := err.(*domain.ProbeError)
	if !ok || probeErr.Code != domain.ErrConnectivityError {
		t.Errorf("expected ErrConnectivityError, got %v", err)
	}
}

func TestSQLServer_DiscoverMetadata(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"version"}).AddRow("Microsoft SQL Server 2022 (RTM) - 16.0.1000.6")
	mock.ExpectQuery("SELECT @@VERSION").WillReturnRows(rows)

	c := sqlserver.NewConnector(db)
	meta, err := c.DiscoverMetadata(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if meta.Name != "sqlserver" || meta.Version != "Microsoft SQL Server 2022 (RTM) - 16.0.1000.6" {
		t.Errorf("unexpected metadata: %+v", meta)
	}
}

func TestSQLServer_DiscoverStructures(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE"}).
		AddRow("AdventureWorks", "Sales", "Customer", "BASE TABLE").
		AddRow("AdventureWorks", "Sales", "vIndividualCustomer", "VIEW")

	mock.ExpectQuery("SELECT DB_NAME\\(\\) AS table_catalog, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES").
		WithArgs("Sales").
		WillReturnRows(rows)

	c := sqlserver.NewConnector(db)
	scope := map[string]any{
		"schemas": []string{"Sales"},
	}

	structures, err := c.DiscoverStructures(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(structures) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structures))
	}
	if structures[0].Name != "Customer" || structures[0].Schema != "Sales" {
		t.Errorf("unexpected structure: %+v", structures[0])
	}
}

func TestSQLServer_DiscoverFields(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{
		"table_catalog", "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE",
		"is_pk", "is_fk", "is_nullable", "COLUMN_DEFAULT", "ref_table", "ref_column",
	}).AddRow("AdventureWorks", "Sales", "Customer", "CustomerID", "int", 1, 0, 0, nil, nil, nil)

	mock.ExpectQuery("SELECT .* FROM INFORMATION_SCHEMA.COLUMNS").
		WithArgs("Sales").
		WillReturnRows(rows)

	c := sqlserver.NewConnector(db)
	scope := map[string]any{
		"schemas": []string{"Sales"},
	}

	fields, err := c.DiscoverFields(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(fields) != 1 {
		t.Fatalf("expected 1 field, got %d", len(fields))
	}
	if !fields[0].IsPK || fields[0].Name != "CustomerID" {
		t.Errorf("unexpected field: %+v", fields[0])
	}
}

func TestSQLServer_DiscoverStatistics(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "row_count", "size_bytes"}).
		AddRow("AdventureWorks", "Sales", "Customer", 19820, 2097152)

	mock.ExpectQuery("SELECT .* FROM sys.tables").
		WithArgs("Sales").
		WillReturnRows(rows)

	c := sqlserver.NewConnector(db)
	scope := map[string]any{
		"schemas": []string{"Sales"},
	}

	stats, err := c.DiscoverStatistics(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(stats) != 1 || stats[0].RowCount != 19820 {
		t.Errorf("unexpected statistics: %+v", stats)
	}
}

func TestSQLServer_DiscoverUsers(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	now := time.Now()
	rows := sqlmock.NewRows([]string{"name", "is_disabled", "create_date"}).
		AddRow("rl_catalog", false, now)

	mock.ExpectQuery("SELECT .* FROM sys.server_principals").
		WillReturnRows(rows)

	c := sqlserver.NewConnector(db)
	users, err := c.DiscoverUsers(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(users) != 1 || users[0].Username != "rl_catalog" {
		t.Errorf("unexpected user: %+v", users)
	}
}
