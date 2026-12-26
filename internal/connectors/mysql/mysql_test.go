package mysql_test

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"rl-probe/internal/connectors/mysql"
	"rl-probe/internal/domain"
)

func TestMySQL_Ping(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectPing().WillReturnError(nil)

	c := mysql.NewConnector(db)
	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("expected no error on ping, got %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestMySQL_PingError(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectPing().WillReturnError(errors.New("connection failed"))

	c := mysql.NewConnector(db)
	err = c.Ping(context.Background())
	if err == nil {
		t.Fatal("expected error on ping, got nil")
	}

	probeErr, ok := err.(*domain.ProbeError)
	if !ok || probeErr.Code != domain.ErrConnectivityError {
		t.Errorf("expected ErrConnectivityError, got %v", err)
	}
}

func TestMySQL_DiscoverMetadata(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"version"}).AddRow("8.0.35")
	mock.ExpectQuery("SELECT VERSION()").WillReturnRows(rows)

	c := mysql.NewConnector(db)
	meta, err := c.DiscoverMetadata(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if meta.Name != "mysql" || meta.Version != "8.0.35" {
		t.Errorf("unexpected metadata: %+v", meta)
	}
}

func TestMySQL_DiscoverStructures(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_schema", "table_schema", "table_name", "table_type", "table_comment"}).
		AddRow("sakila", "sakila", "actor", "BASE TABLE", "Tabla de actores").
		AddRow("sakila", "sakila", "film_list", "VIEW", nil)

	mock.ExpectQuery("SELECT table_schema, table_schema, table_name, table_type, table_comment FROM information_schema.tables").
		WithArgs("sakila").
		WillReturnRows(rows)

	c := mysql.NewConnector(db)
	scope := map[string]any{
		"schemas": []string{"sakila"},
	}

	structures, err := c.DiscoverStructures(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(structures) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structures))
	}
	if structures[0].Name != "actor" || structures[0].Type != "BASE TABLE" {
		t.Errorf("unexpected structure: %+v", structures[0])
	}
}

func TestMySQL_DiscoverFields(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{
		"table_schema", "table_schema", "table_name", "column_name", "column_type",
		"is_pk", "is_fk", "is_nullable", "column_default", "referenced_table_name", "referenced_column_name", "column_comment",
	}).AddRow("sakila", "sakila", "film", "film_id", "smallint unsigned", 1, 0, 0, nil, nil, nil, "Identificador de pelicula")

	mock.ExpectQuery("SELECT .* FROM information_schema.columns").
		WithArgs("sakila").
		WillReturnRows(rows)

	c := mysql.NewConnector(db)
	scope := map[string]any{
		"schemas": []string{"sakila"},
	}

	fields, err := c.DiscoverFields(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(fields) != 1 {
		t.Fatalf("expected 1 field, got %d", len(fields))
	}
	if !fields[0].IsPK || fields[0].Name != "film_id" {
		t.Errorf("unexpected field: %+v", fields[0])
	}
}

func TestMySQL_DiscoverStatistics(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_schema", "table_schema", "table_name", "table_rows", "size"}).
		AddRow("sakila", "sakila", "film", 1000, 163840)

	mock.ExpectQuery("SELECT .* FROM information_schema.tables").
		WithArgs("sakila").
		WillReturnRows(rows)

	c := mysql.NewConnector(db)
	scope := map[string]any{
		"schemas": []string{"sakila"},
	}

	stats, err := c.DiscoverStatistics(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(stats) != 1 || stats[0].RowCount != 1000 {
		t.Errorf("unexpected statistics: %+v", stats)
	}
}

func TestMySQL_DiscoverUsers(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"username", "is_locked", "is_expired", "has_password", "max_connections"}).
		AddRow("rl_catalog@%", 0, 0, 1, 0)

	mock.ExpectQuery("SELECT .* FROM mysql.user").
		WillReturnRows(rows)

	c := mysql.NewConnector(db)
	users, err := c.DiscoverUsers(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(users) != 1 || users[0].Username != "rl_catalog@%" {
		t.Errorf("unexpected user: %+v", users)
	}
}
