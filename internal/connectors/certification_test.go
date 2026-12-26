package connectors_test

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/airflow"
	"rl-probe/internal/connectors/azureblob"
	"rl-probe/internal/connectors/bigquery"
	"rl-probe/internal/connectors/cassandra"
	"rl-probe/internal/connectors/celery"
	"rl-probe/internal/connectors/clickhouse"
	"rl-probe/internal/connectors/databricks"
	"rl-probe/internal/connectors/dbt"
	"rl-probe/internal/connectors/duckdb"
	"rl-probe/internal/connectors/ducklake"
	"rl-probe/internal/connectors/dynamodb"
	"rl-probe/internal/connectors/gcs"
	"rl-probe/internal/connectors/grafana"
	"rl-probe/internal/connectors/iceberg"
	"rl-probe/internal/connectors/kafka"
	"rl-probe/internal/connectors/looker"
	"rl-probe/internal/connectors/mcp"
	"rl-probe/internal/connectors/metabase"
	"rl-probe/internal/connectors/mlflow"
	"rl-probe/internal/connectors/mongodb"
	"rl-probe/internal/connectors/mysql"
	"rl-probe/internal/connectors/nats"
	"rl-probe/internal/connectors/neo4j"
	"rl-probe/internal/connectors/ollama"
	"rl-probe/internal/connectors/openapi"
	"rl-probe/internal/connectors/opensearch"
	"rl-probe/internal/connectors/oracle"
	"rl-probe/internal/connectors/postgresql"
	"rl-probe/internal/connectors/powerbi"
	"rl-probe/internal/connectors/prefect"
	"rl-probe/internal/connectors/prometheus"
	"rl-probe/internal/connectors/qdrant"
	"rl-probe/internal/connectors/rabbitmq"
	"rl-probe/internal/connectors/redis"
	"rl-probe/internal/connectors/s3"
	"rl-probe/internal/connectors/snowflake"
	"rl-probe/internal/connectors/sqlite"
	"rl-probe/internal/connectors/sqlserver"
	"rl-probe/internal/connectors/superset"
	"rl-probe/internal/connectors/tableau"
	"rl-probe/internal/connectors/trino"
	"rl-probe/internal/domain"

	"github.com/DATA-DOG/go-sqlmock"
)

// Compile-time interface certification for all connectors.
var (
	_ connectors.Connector = (*postgresql.Connector)(nil)
	_ connectors.Connector = (*mysql.Connector)(nil)
	_ connectors.Connector = (*oracle.Connector)(nil)
	_ connectors.Connector = (*sqlserver.Connector)(nil)
	_ connectors.Connector = (*mongodb.Connector)(nil)
	_ connectors.Connector = (*openapi.Connector)(nil)
	_ connectors.Connector = (*ollama.Connector)(nil)
	_ connectors.Connector = (*mlflow.Connector)(nil)
	_ connectors.Connector = (*mcp.Connector)(nil)
	_ connectors.Connector = (*clickhouse.Connector)(nil)
	_ connectors.Connector = (*qdrant.Connector)(nil)
	_ connectors.Connector = (*s3.Connector)(nil)
	_ connectors.Connector = (*kafka.Connector)(nil)
	_ connectors.Connector = (*dbt.Connector)(nil)
	_ connectors.Connector = (*opensearch.Connector)(nil)
	_ connectors.Connector = (*redis.Connector)(nil)
	_ connectors.Connector = (*trino.Connector)(nil)
	_ connectors.Connector = (*sqlite.Connector)(nil)
	_ connectors.Connector = (*azureblob.Connector)(nil)
	_ connectors.Connector = (*airflow.Connector)(nil)
	_ connectors.Connector = (*metabase.Connector)(nil)
	_ connectors.Connector = (*prefect.Connector)(nil)
	_ connectors.Connector = (*iceberg.Connector)(nil)
	_ connectors.Connector = (*ducklake.Connector)(nil)
	_ connectors.Connector = (*duckdb.Connector)(nil)
	_ connectors.Connector = (*superset.Connector)(nil)
	_ connectors.Connector = (*grafana.Connector)(nil)
	_ connectors.Connector = (*prometheus.Connector)(nil)
	_ connectors.Connector = (*gcs.Connector)(nil)
	_ connectors.Connector = (*neo4j.Connector)(nil)
	_ connectors.Connector = (*cassandra.Connector)(nil)
	_ connectors.Connector = (*rabbitmq.Connector)(nil)
	_ connectors.Connector = (*nats.Connector)(nil)
	_ connectors.Connector = (*celery.Connector)(nil)
	_ connectors.Connector = (*snowflake.Connector)(nil)
	_ connectors.Connector = (*bigquery.Connector)(nil)
	_ connectors.Connector = (*databricks.Connector)(nil)
	_ connectors.Connector = (*dynamodb.Connector)(nil)
	_ connectors.Connector = (*powerbi.Connector)(nil)
	_ connectors.Connector = (*tableau.Connector)(nil)
	_ connectors.Connector = (*looker.Connector)(nil)
)

func TestScopeFilter_ParseAndEmptyIntersection(t *testing.T) {
	// Absent key -> no restriction
	f := connectors.ParseScopeFilter(nil)
	if f.IsEmptyObjectScope() {
		t.Fatal("nil scope must not be treated as empty object scope")
	}
	if !f.AllowsObject("db", "public", "users") || !f.AllowsUser("alice") {
		t.Fatal("nil scope must allow all objects and users")
	}

	// Empty slice -> empty intersection (deny all)
	fEmpty := connectors.ParseScopeFilter(map[string]any{
		"schemas": []string{},
	})
	if !fEmpty.IsEmptyObjectScope() {
		t.Fatal("explicitly empty schemas slice must report IsEmptyObjectScope=true")
	}
	if fEmpty.AllowsObject("db", "public", "users") {
		t.Fatal("explicitly empty schemas slice must deny all objects")
	}

	// []any slice (from JSON unmarshal / unrestricted mode)
	fAny := connectors.ParseScopeFilter(map[string]any{
		"schemas": []any{"public", "analytics"},
		"tables":  []any{"orders"},
		"users":   []any{"rl_ro"},
	})
	if !fAny.HasSchemas || len(fAny.Schemas) != 2 {
		t.Fatalf("expected 2 schemas from []any, got %+v", fAny.Schemas)
	}
	if !fAny.AllowsObject("db", "public", "orders") {
		t.Fatal("expected public.orders to be allowed")
	}
	if fAny.AllowsObject("db", "public", "secret_table") {
		t.Fatal("expected public.secret_table to be denied by tables filter")
	}
	if !fAny.AllowsUser("rl_ro") || fAny.AllowsUser("admin") {
		t.Fatal("unexpected user filter behavior")
	}
}

func TestCertification_EmptyScopeIntersectionNeverLeaks(t *testing.T) {
	ctx := context.Background()
	emptySchemas := map[string]any{"schemas": []string{}}
	emptyTables := map[string]any{"tables": []string{}}
	emptyUsers := map[string]any{"users": []string{}}

	sqlConnectors := []struct {
		name string
		make func(*sql.DB) connectors.Connector
	}{
		{"postgresql", func(db *sql.DB) connectors.Connector { return postgresql.NewConnector(db) }},
		{"mysql", func(db *sql.DB) connectors.Connector { return mysql.NewConnector(db) }},
		{"oracle", func(db *sql.DB) connectors.Connector { return oracle.NewConnector(db) }},
		{"sqlserver", func(db *sql.DB) connectors.Connector { return sqlserver.NewConnector(db) }},
	}

	for _, tc := range sqlConnectors {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New: %v", err)
			}
			defer db.Close()

			c := tc.make(db)

			// No SQL queries should be executed when scope intersection is empty!
			structs, err := c.DiscoverStructures(ctx, emptySchemas)
			if err != nil || len(structs) != 0 {
				t.Fatalf("%s DiscoverStructures(emptySchemas) = (%d, %v), want (0, nil)", tc.name, len(structs), err)
			}
			fields, err := c.DiscoverFields(ctx, emptyTables)
			if err != nil || len(fields) != 0 {
				t.Fatalf("%s DiscoverFields(emptyTables) = (%d, %v), want (0, nil)", tc.name, len(fields), err)
			}
			stats, err := c.DiscoverStatistics(ctx, emptySchemas)
			if err != nil || len(stats) != 0 {
				t.Fatalf("%s DiscoverStatistics(emptySchemas) = (%d, %v), want (0, nil)", tc.name, len(stats), err)
			}
			users, err := c.DiscoverUsers(ctx, emptyUsers)
			if err != nil || len(users) != 0 {
				t.Fatalf("%s DiscoverUsers(emptyUsers) = (%d, %v), want (0, nil)", tc.name, len(users), err)
			}

			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("%s executed unexpected queries on empty scope: %v", tc.name, err)
			}
		})
	}

	t.Run("mongodb", func(t *testing.T) {
		c := mongodb.NewConnector(&certMongoDriver{}, "testdb")
		if s, err := c.DiscoverStructures(ctx, emptySchemas); err != nil || len(s) != 0 {
			t.Fatalf("mongodb DiscoverStructures(emptySchemas) = (%d, %v)", len(s), err)
		}
		if f, err := c.DiscoverFields(ctx, emptyTables); err != nil || len(f) != 0 {
			t.Fatalf("mongodb DiscoverFields(emptyTables) = (%d, %v)", len(f), err)
		}
		if st, err := c.DiscoverStatistics(ctx, emptySchemas); err != nil || len(st) != 0 {
			t.Fatalf("mongodb DiscoverStatistics(emptySchemas) = (%d, %v)", len(st), err)
		}
		if u, err := c.DiscoverUsers(ctx, emptyUsers); err != nil || len(u) != 0 {
			t.Fatalf("mongodb DiscoverUsers(emptyUsers) = (%d, %v)", len(u), err)
		}
	})

	t.Run("openapi", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Fatal("openapi should not fetch spec when scope intersection is empty")
		}))
		defer srv.Close()

		c := openapi.NewConnector(openapi.Config{TargetID: "api", SpecURL: srv.URL})
		if s, err := c.DiscoverStructures(ctx, emptySchemas); err != nil || len(s) != 0 {
			t.Fatalf("openapi DiscoverStructures(emptySchemas) = (%d, %v)", len(s), err)
		}
		if f, err := c.DiscoverFields(ctx, emptyTables); err != nil || len(f) != 0 {
			t.Fatalf("openapi DiscoverFields(emptyTables) = (%d, %v)", len(f), err)
		}
		if st, err := c.DiscoverStatistics(ctx, emptySchemas); err != nil || len(st) != 0 {
			t.Fatalf("openapi DiscoverStatistics(emptySchemas) = (%d, %v)", len(st), err)
		}
		if u, err := c.DiscoverUsers(ctx, emptyUsers); err != nil || len(u) != 0 {
			t.Fatalf("openapi DiscoverUsers(emptyUsers) = (%d, %v)", len(u), err)
		}
	})

	aiHTTPConnectors := []struct {
		name string
		make func(url string) connectors.Connector
	}{
		{"ollama", func(url string) connectors.Connector {
			return ollama.NewConnector(ollama.Config{TargetID: "ol", Mode: ollama.ModeOllama, BaseURL: url})
		}},
		{"openai_compat", func(url string) connectors.Connector {
			return ollama.NewConnector(ollama.Config{TargetID: "oai", Mode: ollama.ModeOpenAICompat, BaseURL: url})
		}},
		{"mlflow", func(url string) connectors.Connector {
			return mlflow.NewConnector(mlflow.Config{TargetID: "ml", BaseURL: url})
		}},
		{"mcp", func(url string) connectors.Connector {
			return mcp.NewConnector(mcp.Config{TargetID: "mc", Endpoint: url})
		}},
	}

	for _, tc := range aiHTTPConnectors {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Fatalf("%s should not perform HTTP calls when scope intersection is empty", tc.name)
			}))
			defer srv.Close()

			c := tc.make(srv.URL)
			if s, err := c.DiscoverStructures(ctx, emptySchemas); err != nil || len(s) != 0 {
				t.Fatalf("%s DiscoverStructures(emptySchemas) = (%d, %v)", tc.name, len(s), err)
			}
			if f, err := c.DiscoverFields(ctx, emptyTables); err != nil || len(f) != 0 {
				t.Fatalf("%s DiscoverFields(emptyTables) = (%d, %v)", tc.name, len(f), err)
			}
			if st, err := c.DiscoverStatistics(ctx, emptySchemas); err != nil || len(st) != 0 {
				t.Fatalf("%s DiscoverStatistics(emptySchemas) = (%d, %v)", tc.name, len(st), err)
			}
			if u, err := c.DiscoverUsers(ctx, emptyUsers); err != nil || len(u) != 0 {
				t.Fatalf("%s DiscoverUsers(emptyUsers) = (%d, %v)", tc.name, len(u), err)
			}
		})
	}
}

func TestCertification_UnrestrictedAnySliceAndTableUserFiltering(t *testing.T) {
	ctx := context.Background()

	t.Run("postgresql_any_slice_and_tables_and_users", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("sqlmock.New: %v", err)
		}
		defer db.Close()

		sRows := sqlmock.NewRows([]string{"table_catalog", "table_schema", "table_name", "table_type", "description"}).
			AddRow("appdb", "public", "orders", "BASE TABLE", nil).
			AddRow("appdb", "public", "secret_audit", "BASE TABLE", nil)
		mock.ExpectQuery(`ANY\(\$1\)`).WithArgs("{public}").WillReturnRows(sRows)

		c := postgresql.NewConnector(db)
		structs, err := c.DiscoverStructures(ctx, map[string]any{
			"schemas": []any{"public"},
			"tables":  []any{"orders"},
		})
		if err != nil {
			t.Fatalf("DiscoverStructures error: %v", err)
		}
		if len(structs) != 1 || structs[0].Name != "orders" {
			t.Fatalf("expected only [orders], got %+v", structs)
		}

		uRows := sqlmock.NewRows([]string{
			"username", "is_expired", "is_locked", "description", "has_password",
			"inherits", "connection_limit", "rolsuper", "rolcreatedb", "rolcreaterole",
			"rolreplication", "rolbypassrls", "rolvaliduntil",
		}).
			AddRow("rl_ro", false, false, nil, true, true, -1, false, false, false, false, false, nil).
			AddRow("postgres", false, false, nil, true, true, -1, true, true, true, true, true, nil)
		mock.ExpectQuery(`FROM pg_roles`).WillReturnRows(uRows)

		users, err := c.DiscoverUsers(ctx, map[string]any{"users": []any{"rl_ro"}})
		if err != nil {
			t.Fatalf("DiscoverUsers error: %v", err)
		}
		if len(users) != 1 || users[0].Username != "rl_ro" {
			t.Fatalf("expected only rl_ro, got %+v", users)
		}
	})

	t.Run("mongodb_any_slice_and_database_and_users", func(t *testing.T) {
		drv := &certMongoDriver{
			collections: []string{"movies", "users", "audit_logs"},
			users: []connectors.User{
				{Username: "rl_ro", Permissions: []string{"read"}},
				{Username: "root", Permissions: []string{"root"}},
			},
		}
		c := mongodb.NewConnector(drv, "sample_mflix")

		structs, err := c.DiscoverStructures(ctx, map[string]any{
			"databases": []any{"sample_mflix"},
			"schemas":   []any{"movies", "users"},
			"tables":    []any{"movies"},
		})
		if err != nil {
			t.Fatalf("DiscoverStructures error: %v", err)
		}
		if len(structs) != 1 || structs[0].Name != "movies" {
			t.Fatalf("expected only [movies], got %+v", structs)
		}

		// Wrong database must return empty
		structsWrongDB, err := c.DiscoverStructures(ctx, map[string]any{"databases": []string{"other_db"}})
		if err != nil || len(structsWrongDB) != 0 {
			t.Fatalf("expected 0 structures for other_db, got %+v, err=%v", structsWrongDB, err)
		}

		users, err := c.DiscoverUsers(ctx, map[string]any{"users": []string{"rl_ro"}})
		if err != nil {
			t.Fatalf("DiscoverUsers error: %v", err)
		}
		if len(users) != 1 || users[0].Username != "rl_ro" {
			t.Fatalf("expected only rl_ro, got %+v", users)
		}
	})
}

func TestCertification_ContextCancellationAndErrorHygiene(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	secretToken := "super-secret-bearer-token-xyz"
	apiConn := openapi.NewConnector(openapi.Config{
		TargetID: "petstore",
		SpecURL:  srv.URL,
		Token:    secretToken,
	})

	err := apiConn.Ping(canceledCtx)
	if err == nil {
		t.Fatal("expected error on canceled context")
	}
	probeErr, ok := err.(*domain.ProbeError)
	if !ok {
		t.Fatalf("expected *domain.ProbeError, got %T", err)
	}
	if strings.Contains(probeErr.Error(), secretToken) {
		t.Fatal("error message leaked secret token")
	}
}

type certMongoDriver struct {
	collections []string
	users       []connectors.User
}

func (m *certMongoDriver) Ping(ctx context.Context) error                  { return nil }
func (m *certMongoDriver) GetBuildInfo(ctx context.Context) (string, error) { return "8.0.0", nil }
func (m *certMongoDriver) ListCollections(ctx context.Context) ([]string, error) {
	return m.collections, nil
}
func (m *certMongoDriver) SampleFields(ctx context.Context, collName string) ([]connectors.Field, error) {
	return nil, nil
}
func (m *certMongoDriver) GetCollectionStats(ctx context.Context, collName string) (int64, int64, error) {
	return 0, 0, nil
}
func (m *certMongoDriver) ListUsers(ctx context.Context) ([]connectors.User, error) {
	return m.users, nil
}
func (m *certMongoDriver) Close(ctx context.Context) error { return nil }
