package oracle_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"rl-probe/internal/connectors/oracle"
	"rl-probe/internal/domain"
)

func TestOracle_Ping(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectPing().WillReturnError(nil)

	c := oracle.NewConnector(db)
	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("expected no error on ping, got %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestOracle_PingError(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectPing().WillReturnError(errors.New("ora-12541: TNS:no listener"))

	c := oracle.NewConnector(db)
	err = c.Ping(context.Background())
	if err == nil {
		t.Fatal("expected error on ping, got nil")
	}

	probeErr, ok := err.(*domain.ProbeError)
	if !ok || probeErr.Code != domain.ErrConnectivityError {
		t.Errorf("expected ErrConnectivityError, got %v", err)
	}
}

func TestOracle_DiscoverMetadata(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"banner"}).AddRow("Oracle Database 21c Express Edition Release 21.0.0.0.0 - Production")
	mock.ExpectQuery("SELECT BANNER FROM V\\$VERSION WHERE ROWNUM = 1").WillReturnRows(rows)

	c := oracle.NewConnector(db)
	meta, err := c.DiscoverMetadata(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if meta.Name != "oracle" || meta.Version != "Oracle Database 21c Express Edition Release 21.0.0.0.0 - Production" {
		t.Errorf("unexpected metadata: %+v", meta)
	}
}

func TestOracle_DiscoverStructures(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "table_type"}).
		AddRow("ORACLE", "SH", "CUSTOMERS", "BASE TABLE").
		AddRow("ORACLE", "SH", "SALES", "BASE TABLE").
		AddRow("ORACLE", "SH", "PROFITS", "VIEW")

	mock.ExpectQuery(`SELECT table_catalog, table_schema, TABLE_NAME, table_type FROM \([\s\S]*FROM ALL_TABLES UNION ALL[\s\S]*FROM ALL_VIEWS[\s\S]*WHERE table_schema IN \(:1\)`).
		WithArgs("SH").
		WillReturnRows(rows)

	c := oracle.NewConnector(db)
	scope := map[string]any{
		"schemas": []string{"SH"},
	}

	structures, err := c.DiscoverStructures(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(structures) != 3 {
		t.Fatalf("expected 3 structures, got %d", len(structures))
	}
	if structures[0].Name != "CUSTOMERS" || structures[0].Schema != "SH" || structures[0].Type != "BASE TABLE" {
		t.Errorf("unexpected first structure: %+v", structures[0])
	}
	if structures[2].Name != "PROFITS" || structures[2].Type != "VIEW" {
		t.Errorf("expected PROFITS VIEW structure, got %+v", structures[2])
	}
}

func TestOracle_DiscoverStructures_ExcludesOracleMaintained(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "table_type"}).
		AddRow("ORACLE", "SH", "CUSTOMERS", "BASE TABLE").
		AddRow("ORACLE", "SH", "SALES_V", "VIEW")

	mock.ExpectQuery(`table_schema IN \(SELECT USERNAME FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'N'\) AND table_schema NOT IN \('SYS', 'SYSTEM', 'OUTLN', 'DBSNMP', 'APPQOSSYS', 'AUDSYS', 'DBSFWUSER', 'DVSYS', 'GSMADMIN_INTERNAL', 'LBACSYS', 'OJVMSYS', 'OLAPSYS', 'ORDDATA'`).
		WillReturnRows(rows)

	c := oracle.NewConnector(db)
	structures, err := c.DiscoverStructures(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(structures) != 2 {
		t.Fatalf("expected 2 structures, got %d", len(structures))
	}
	if structures[1].Type != "VIEW" {
		t.Errorf("expected VIEW type, got %s", structures[1].Type)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestOracle_DiscoverStructures_FallbackWithoutOracleMaintained(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectQuery(`ORACLE_MAINTAINED = 'N'`).
		WillReturnError(errors.New(`ORA-00904: "ORACLE_MAINTAINED": invalid identifier`))

	rows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "table_type"}).
		AddRow("ORACLE", "SH", "CUSTOMERS", "BASE TABLE")

	mock.ExpectQuery(`WHERE table_schema NOT IN \('SYS', 'SYSTEM', 'OUTLN', 'DBSNMP', 'APPQOSSYS', 'AUDSYS', 'DBSFWUSER', 'DVSYS', 'GSMADMIN_INTERNAL', 'LBACSYS', 'OJVMSYS', 'OLAPSYS', 'ORDDATA'`).
		WillReturnRows(rows)

	c := oracle.NewConnector(db)
	structures, err := c.DiscoverStructures(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected fallback to succeed, got %v", err)
	}
	if len(structures) != 1 || structures[0].Schema != "SH" {
		t.Errorf("unexpected structures: %+v", structures)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestOracle_DiscoverFields(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{
		"table_catalog", "owner", "table_name", "column_name", "data_type",
		"is_pk", "is_fk", "is_nullable", "data_default", "ref_table", "ref_column",
	}).AddRow("ORACLE", "SH", "CUSTOMERS", "CUST_ID", "NUMBER", 1, 0, 0, nil, nil, nil)

	mock.ExpectQuery("SELECT .* FROM ALL_TAB_COLS c").
		WithArgs("SH").
		WillReturnRows(rows)

	c := oracle.NewConnector(db)
	scope := map[string]any{
		"schemas": []string{"SH"},
	}

	fields, err := c.DiscoverFields(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(fields) != 1 {
		t.Fatalf("expected 1 field, got %d", len(fields))
	}
	if !fields[0].IsPK || fields[0].Name != "CUST_ID" {
		t.Errorf("unexpected field: %+v", fields[0])
	}
}

func TestOracle_DiscoverStatistics(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "owner", "table_name", "row_count", "size_bytes"}).
		AddRow("ORACLE", "SH", "CUSTOMERS", 55500, 10485760)

	mock.ExpectQuery("SELECT .* FROM ALL_TABLES").
		WithArgs("SH").
		WillReturnRows(rows)

	c := oracle.NewConnector(db)
	scope := map[string]any{
		"schemas": []string{"SH"},
	}

	stats, err := c.DiscoverStatistics(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(stats) != 1 || stats[0].RowCount != 55500 {
		t.Errorf("unexpected statistics: %+v", stats)
	}
}

func TestOracle_DiscoverUsers(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	created := time.Date(2025, 1, 15, 10, 0, 0, 0, time.UTC)
	expiry := time.Date(2026, 6, 30, 0, 0, 0, 0, time.UTC)
	rows := sqlmock.NewRows([]string{"username", "is_locked", "is_expired", "created", "expiry_date"}).
		AddRow("RL_CATALOG", 0, 0, created, nil).
		AddRow("LEGACY_USER", 1, 1, created, expiry)

	mock.ExpectQuery("SELECT .* FROM DBA_USERS\\s+ORDER BY USERNAME").
		WillReturnRows(rows)

	c := oracle.NewConnector(db)
	users, err := c.DiscoverUsers(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(users) != 2 {
		t.Fatalf("expected 2 users, got %d", len(users))
	}

	if users[0].Username != "RL_CATALOG" || users[0].IsLocked || users[0].IsExpired || users[0].ExpirationDate != nil {
		t.Errorf("unexpected first user: %+v", users[0])
	}
	if users[0].CreationDate == nil || !users[0].CreationDate.Equal(created) {
		t.Errorf("expected creation date %v, got %v", created, users[0].CreationDate)
	}

	if users[1].Username != "LEGACY_USER" || !users[1].IsLocked || !users[1].IsExpired {
		t.Errorf("unexpected second user: %+v", users[1])
	}
	if users[1].ExpirationDate == nil || !users[1].ExpirationDate.Equal(expiry) {
		t.Errorf("expected expiration date %v, got %v", expiry, users[1].ExpirationDate)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestOracle_DiscoverUsers_FallbackToAllUsers(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	created := time.Date(2025, 2, 20, 8, 30, 0, 0, time.UTC)

	mock.ExpectQuery("SELECT .* FROM DBA_USERS\\s+ORDER BY USERNAME").
		WillReturnError(errors.New("ORA-00942: table or view does not exist"))

	fallbackRows := sqlmock.NewRows([]string{"username", "created"}).
		AddRow("RL_CATALOG", created).
		AddRow("READONLY_APP", nil)

	mock.ExpectQuery("SELECT\\s+USERNAME,\\s+CREATED\\s+FROM ALL_USERS\\s+ORDER BY USERNAME").
		WillReturnRows(fallbackRows)

	c := oracle.NewConnector(db)
	users, err := c.DiscoverUsers(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected fallback to succeed without error, got %v", err)
	}

	if len(users) != 2 {
		t.Fatalf("expected 2 users, got %d", len(users))
	}

	if users[0].Username != "RL_CATALOG" || users[0].IsLocked || users[0].IsExpired || users[0].ExpirationDate != nil {
		t.Errorf("unexpected first fallback user: %+v", users[0])
	}
	if users[0].CreationDate == nil || !users[0].CreationDate.Equal(created) {
		t.Errorf("expected creation date %v, got %v", created, users[0].CreationDate)
	}

	if users[1].Username != "READONLY_APP" || users[1].IsLocked || users[1].IsExpired || users[1].CreationDate != nil || users[1].ExpirationDate != nil {
		t.Errorf("unexpected second fallback user: %+v", users[1])
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestOracle_DiscoverUsers_BothFail(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectQuery("SELECT .* FROM DBA_USERS\\s+ORDER BY USERNAME").
		WillReturnError(errors.New("ORA-00942: table or view does not exist"))

	mock.ExpectQuery("SELECT\\s+USERNAME,\\s+CREATED\\s+FROM ALL_USERS\\s+ORDER BY USERNAME").
		WillReturnError(errors.New("ORA-01031: insufficient privileges"))

	c := oracle.NewConnector(db)
	users, err := c.DiscoverUsers(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error when both DBA_USERS and ALL_USERS fail, got nil")
	}
	if users != nil {
		t.Errorf("expected nil users on error, got %+v", users)
	}

	probeErr, ok := err.(*domain.ProbeError)
	if !ok || probeErr.Code != domain.ErrQueryError {
		t.Errorf("expected ErrQueryError, got %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestOracle_DiscoverFields_ExcludesOracleMaintained(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{
		"table_catalog", "owner", "table_name", "column_name", "data_type",
		"is_pk", "is_fk", "is_nullable", "data_default", "ref_table", "ref_column",
	}).AddRow("ORACLE", "SH", "SALES", "CUST_ID", "NUMBER", 0, 1, 0, nil, "CUSTOMERS", "CUST_ID")

	mock.ExpectQuery(`c\.OWNER IN \(SELECT USERNAME FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'N'\) AND c\.OWNER NOT IN \('SYS'.*'AUDSYS'.*'XS\$NULL'\)`).
		WillReturnRows(rows)

	c := oracle.NewConnector(db)
	fields, err := c.DiscoverFields(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(fields) != 1 || !fields[0].IsFK {
		t.Errorf("unexpected fields: %+v", fields)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}

func TestOracle_DiscoverStatistics_ExcludesOracleMaintained(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	defer db.Close()

	rows := sqlmock.NewRows([]string{"table_catalog", "owner", "table_name", "row_count", "size_bytes"}).
		AddRow("ORACLE", "SH", "CUSTOMERS", 55500, 10485760)

	mock.ExpectQuery(`OWNER IN \(SELECT USERNAME FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'N'\) AND OWNER NOT IN \('SYS'.*'AUDSYS'.*'XS\$NULL'\)`).
		WillReturnRows(rows)

	c := oracle.NewConnector(db)
	stats, err := c.DiscoverStatistics(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(stats) != 1 || stats[0].Schema != "SH" {
		t.Errorf("unexpected stats: %+v", stats)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
}
