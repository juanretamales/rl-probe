package server

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"strings"

	"rl-probe/internal/config"
	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/airflow"
	"rl-probe/internal/connectors/alertmanager"
	"rl-probe/internal/connectors/amundsen"
	"rl-probe/internal/connectors/athena"
	"rl-probe/internal/connectors/atlas"
	"rl-probe/internal/connectors/azureblob"
	"rl-probe/internal/connectors/bigquery"
	"rl-probe/internal/connectors/bigtable"
	"rl-probe/internal/connectors/cassandra"
	"rl-probe/internal/connectors/cataloghttp"
	"rl-probe/internal/connectors/celery"
	"rl-probe/internal/connectors/clickhouse"
	"rl-probe/internal/connectors/couchbase"
	"rl-probe/internal/connectors/dagster"
	"rl-probe/internal/connectors/databend"
	"rl-probe/internal/connectors/databricks"
	"rl-probe/internal/connectors/dbt"
	"rl-probe/internal/connectors/dremio"
	"rl-probe/internal/connectors/druid"
	"rl-probe/internal/connectors/duckdb"
	"rl-probe/internal/connectors/ducklake"
	"rl-probe/internal/connectors/dynamodb"
	"rl-probe/internal/connectors/flink"
	"rl-probe/internal/connectors/gcs"
	"rl-probe/internal/connectors/glue"
	"rl-probe/internal/connectors/grafana"
	"rl-probe/internal/connectors/graphite"
	"rl-probe/internal/connectors/hive"
	"rl-probe/internal/connectors/iceberg"
	"rl-probe/internal/connectors/influxdb"
	"rl-probe/internal/connectors/jaeger"
	"rl-probe/internal/connectors/kafka"
	"rl-probe/internal/connectors/kafkaconnect"
	"rl-probe/internal/connectors/kinesis"
	"rl-probe/internal/connectors/lightdash"
	"rl-probe/internal/connectors/loki"
	"rl-probe/internal/connectors/looker"
	"rl-probe/internal/connectors/mcp"
	"rl-probe/internal/connectors/metabase"
	"rl-probe/internal/connectors/mimir"
	"rl-probe/internal/connectors/mlflow"
	"rl-probe/internal/connectors/mongodb"
	"rl-probe/internal/connectors/mysql"
	"rl-probe/internal/connectors/nats"
	"rl-probe/internal/connectors/neo4j"
	"rl-probe/internal/connectors/nifi"
	"rl-probe/internal/connectors/ollama"
	"rl-probe/internal/connectors/openapi"
	"rl-probe/internal/connectors/openlineage"
	"rl-probe/internal/connectors/opensearch"
	"rl-probe/internal/connectors/oracle"
	"rl-probe/internal/connectors/pinot"
	"rl-probe/internal/connectors/postgresql"
	"rl-probe/internal/connectors/powerbi"
	"rl-probe/internal/connectors/prefect"
	"rl-probe/internal/connectors/prometheus"
	"rl-probe/internal/connectors/pubsub"
	"rl-probe/internal/connectors/pyroscope"
	"rl-probe/internal/connectors/qdrant"
	"rl-probe/internal/connectors/questdb"
	"rl-probe/internal/connectors/rabbitmq"
	"rl-probe/internal/connectors/redash"
	"rl-probe/internal/connectors/redis"
	"rl-probe/internal/connectors/restutil"
	"rl-probe/internal/connectors/rill"
	"rl-probe/internal/connectors/s3"
	"rl-probe/internal/connectors/sagemaker"
	"rl-probe/internal/connectors/salesforce"
	"rl-probe/internal/connectors/sftp"
	"rl-probe/internal/connectors/snowflake"
	"rl-probe/internal/connectors/solr"
	"rl-probe/internal/connectors/sqlite"
	"rl-probe/internal/connectors/sqlserver"
	"rl-probe/internal/connectors/superset"
	"rl-probe/internal/connectors/tableau"
	"rl-probe/internal/connectors/tempo"
	"rl-probe/internal/connectors/trino"
	"rl-probe/internal/connectors/vertica"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// ConnectorFactory is responsible for instantiating the right connector based on the target configuration
type ConnectorFactory struct {
	enableBeta bool
}

func NewConnectorFactory() *ConnectorFactory {
	return &ConnectorFactory{}
}

// NewConnectorFactoryWithOptions creates a factory with explicit beta-connector toggle.
func NewConnectorFactoryWithOptions(enableBeta bool) *ConnectorFactory {
	return &ConnectorFactory{enableBeta: enableBeta}
}

func (f *ConnectorFactory) isBetaEnabled(connector string) bool {
	if f.enableBeta {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(os.Getenv("RL_ENABLE_BETA_CONNECTORS")), "true") {
		return true
	}
	envKey := "RL_ENABLE_CONNECTOR_" + strings.ToUpper(strings.ReplaceAll(connector, "-", "_"))
	return strings.EqualFold(strings.TrimSpace(os.Getenv(envKey)), "true")
}

func (f *ConnectorFactory) Create(target config.TargetConfig) (connectors.Connector, error) {
	if config.IsBetaConnector(target.Connector) && !f.isBetaEnabled(target.Connector) {
		return nil, fmt.Errorf("connector %q is in BETA (not live-verified) and disabled by default; set probe.enable_beta_connectors=true or RL_ENABLE_BETA_CONNECTORS=true to enable", target.Connector)
	}
	switch target.Connector {
	case "postgresql", "cockroach", "timescale", "greenplum":
		port := target.Port
		if port <= 0 {
			if target.Connector == "cockroach" {
				port = 26257
			} else {
				port = 5432
			}
		}
		u := &url.URL{
			Scheme:   "postgres",
			Host:     fmt.Sprintf("%s:%d", target.Host, port),
			Path:     "/" + target.Database,
			RawQuery: "sslmode=disable",
		}
		if target.Password != "" {
			u.User = url.UserPassword(target.User, target.Password)
		} else if target.User != "" {
			u.User = url.User(target.User)
		}
		db, err := sql.Open("postgres", u.String())
		if err != nil {
			return nil, fmt.Errorf("failed to open %s connection: %w", target.Connector, err)
		}
		return postgresql.NewConnector(db), nil

	case "redshift":
		sslmode := "require"
		if target.Host == "localhost" || target.Host == "127.0.0.1" {
			sslmode = "disable"
		}
		u := &url.URL{
			Scheme:   "postgres",
			Host:     fmt.Sprintf("%s:%d", target.Host, target.Port),
			Path:     "/" + target.Database,
			RawQuery: "sslmode=" + sslmode,
		}
		if target.Password != "" {
			u.User = url.UserPassword(target.User, target.Password)
		} else if target.User != "" {
			u.User = url.User(target.User)
		}
		db, err := sql.Open("postgres", u.String())
		if err != nil {
			return nil, fmt.Errorf("failed to open redshift connection: %w", err)
		}
		return postgresql.NewConnector(db), nil

	case "mysql", "mariadb", "doris", "starrocks", "singlestore":
		port := target.Port
		if port <= 0 {
			if target.Connector == "doris" || target.Connector == "starrocks" {
				port = 9030
			} else {
				port = 3306
			}
		}
		connStr := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true",
			target.User, target.Password, target.Host, port, target.Database)
		db, err := sql.Open("mysql", connStr)
		if err != nil {
			return nil, fmt.Errorf("failed to open %s connection: %w", target.Connector, err)
		}
		return mysql.NewConnector(db), nil

	case "sqlserver":
		q := url.Values{}
		if target.Database != "" {
			q.Add("database", target.Database)
		}
		q.Add("encrypt", "true")
		q.Add("trustServerCertificate", "true")

		u := &url.URL{
			Scheme:   "sqlserver",
			User:     url.UserPassword(target.User, target.Password),
			Host:     fmt.Sprintf("%s:%d", target.Host, target.Port),
			RawQuery: q.Encode(),
		}
		db, err := sql.Open("sqlserver", u.String())
		if err != nil {
			return nil, fmt.Errorf("failed to open sqlserver connection: %w", err)
		}
		return sqlserver.NewConnector(db), nil

	case "oracle":
		serviceName := target.ServiceName
		if serviceName == "" {
			serviceName = target.Database
		}
		u := &url.URL{
			Scheme: "oracle",
			User:   url.UserPassword(target.User, target.Password),
			Host:   fmt.Sprintf("%s:%d", target.Host, target.Port),
			Path:   serviceName,
		}
		db, err := sql.Open("oracle", u.String())
		if err != nil {
			return nil, fmt.Errorf("failed to open oracle connection: %w", err)
		}
		return oracle.NewConnector(db), nil

	case "mongodb":
		var uri string
		if target.User != "" {
			uri = fmt.Sprintf("mongodb://%s:%s@%s:%d/?authSource=admin",
				url.QueryEscape(target.User), url.QueryEscape(target.Password), target.Host, target.Port)
		} else {
			uri = fmt.Sprintf("mongodb://%s:%d", target.Host, target.Port)
		}

		client, err := mongo.Connect(options.Client().ApplyURI(uri))
		if err != nil {
			return nil, fmt.Errorf("failed to connect to mongodb: %w", err)
		}
		return mongodb.NewDefaultConnector(client, target.Database), nil

	case "openapi":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return openapi.NewConnector(openapi.Config{
			TargetID:   target.ID,
			SpecURL:    target.SpecURL,
			SpecFile:   target.SpecFile,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "ollama", "openai_compat":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return ollama.NewConnector(ollama.Config{
			TargetID:   target.ID,
			Mode:       target.Connector,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "mlflow":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return mlflow.NewConnector(mlflow.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "mcp":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return mcp.NewConnector(mcp.Config{
			TargetID:   target.ID,
			Endpoint:   target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "clickhouse":
		return clickhouse.NewConnector(clickhouse.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Port:     target.Port,
			Database: target.Database,
			User:     target.User,
			Password: target.Password,
		}), nil

	case "qdrant":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return qdrant.NewConnector(qdrant.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "s3":
		secretKey := target.Password
		if secretKey == "" && target.TokenEnv != "" {
			secretKey = os.Getenv(target.TokenEnv)
		}
		return s3.NewConnector(s3.Config{
			TargetID:  target.ID,
			BaseURL:   target.SpecURL,
			Host:      target.Host,
			Port:      target.Port,
			Bucket:    target.Database,
			Region:    target.ServiceName,
			AccessKey: target.User,
			SecretKey: secretKey,
		}), nil

	case "kafka":
		return kafka.NewConnector(kafka.Config{
			TargetID:          target.ID,
			Host:              target.Host,
			Port:              target.Port,
			Database:          target.Database,
			User:              target.User,
			Password:          target.Password,
			SchemaRegistryURL: target.SpecURL,
		}), nil

	case "dbt":
		return dbt.NewConnector(dbt.Config{
			TargetID:     target.ID,
			ManifestPath: target.SpecFile,
			Database:     target.Database,
		}), nil

	case "opensearch", "elasticsearch":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return opensearch.NewConnector(opensearch.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			User:       target.User,
			Password:   target.Password,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "redis", "valkey", "garnet":
		return redis.NewConnector(redis.Config{
			TargetID: target.ID,
			Host:     target.Host,
			Port:     target.Port,
			Database: target.Database,
			User:     target.User,
			Password: target.Password,
		}), nil

	case "trino", "presto":
		return trino.NewConnector(trino.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Port:     target.Port,
			Catalog:  target.Database,
			User:     target.User,
			Password: target.Password,
		}), nil

	case "sqlite":
		dbPath := target.SpecFile
		if dbPath == "" {
			dbPath = target.Database
		}
		if dbPath == "" {
			return nil, fmt.Errorf("sqlite requires spec_file or database path")
		}
		dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=query_only(1)", dbPath)
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			return nil, fmt.Errorf("failed to open sqlite file: %w", err)
		}
		return sqlite.NewConnector(db, target.ID, dbPath), nil

	case "azure_blob":
		key := target.Password
		if key == "" && target.TokenEnv != "" {
			key = os.Getenv(target.TokenEnv)
		}
		return azureblob.NewConnector(azureblob.Config{
			TargetID:    target.ID,
			BaseURL:     target.SpecURL,
			Host:        target.Host,
			Port:        target.Port,
			AccountName: target.User,
			AccountKey:  key,
			Container:   target.Database,
		}), nil

	case "airflow":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return airflow.NewConnector(airflow.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			User:       target.User,
			Password:   target.Password,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "metabase":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return metabase.NewConnector(metabase.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			User:       target.User,
			Password:   target.Password,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "prefect":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return prefect.NewConnector(prefect.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "iceberg_rest":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return iceberg.NewConnector(iceberg.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			Prefix:     target.ServiceName,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "ducklake":
		if target.SpecFile != "" {
			dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=query_only(1)", target.SpecFile)
			db, err := sql.Open("sqlite", dsn)
			if err != nil {
				return nil, fmt.Errorf("failed to open ducklake sqlite catalog: %w", err)
			}
			dbName := target.Database
			if dbName == "" {
				dbName = target.ID
			}
			return ducklake.NewConnector(db, dbName), nil
		}
		connStr := fmt.Sprintf("host=%s port=%d dbname=%s user=%s password=%s sslmode=disable",
			target.Host, target.Port, target.Database, target.User, target.Password)
		db, err := sql.Open("postgres", connStr)
		if err != nil {
			return nil, fmt.Errorf("failed to open ducklake postgres catalog: %w", err)
		}
		return ducklake.NewConnector(db, target.Database), nil

	case "duckdb":
		filePath := target.SpecFile
		if filePath == "" {
			filePath = target.Database
		}
		return duckdb.NewConnector(duckdb.Config{
			TargetID: target.ID,
			FilePath: filePath,
			Database: target.ID,
		}), nil

	case "superset":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return superset.NewConnector(superset.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			User:       target.User,
			Password:   target.Password,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "grafana":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return grafana.NewConnector(grafana.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			User:       target.User,
			Password:   target.Password,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "prometheus", "exporter", "prometheus_exporter":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return prometheus.NewConnector(prometheus.Config{
			TargetID:   target.ID,
			Mode:       target.Connector,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			User:       target.User,
			Password:   target.Password,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "gcs":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return gcs.NewConnector(gcs.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Project:    target.ServiceName,
			Bucket:     target.Database,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "neo4j":
		return neo4j.NewConnector(neo4j.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Port:     target.Port,
			Database: target.Database,
			User:     target.User,
			Password: target.Password,
		}), nil

	case "cassandra":
		return cassandra.NewConnector(cassandra.Config{
			TargetID: target.ID,
			Host:     target.Host,
			Port:     target.Port,
			Keyspace: target.Database,
			User:     target.User,
			Password: target.Password,
		}), nil

	case "rabbitmq":
		return rabbitmq.NewConnector(rabbitmq.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Port:     target.Port,
			VHost:    target.Database,
			User:     target.User,
			Password: target.Password,
		}), nil

	case "nats":
		return nats.NewConnector(nats.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Port:     target.Port,
			Database: target.Database,
		}), nil

	case "celery", "flower":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return celery.NewConnector(celery.Config{
			TargetID:   target.ID,
			BaseURL:    target.SpecURL,
			Host:       target.Host,
			Port:       target.Port,
			Database:   target.Database,
			User:       target.User,
			Password:   target.Password,
			AuthHeader: target.AuthHeader,
			Token:      token,
		}), nil

	case "snowflake":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return snowflake.NewConnector(snowflake.Config{
			TargetID:  target.ID,
			BaseURL:   target.SpecURL,
			Host:      target.Host,
			Database:  target.Database,
			Warehouse: target.ServiceName,
			Role:      target.User,
			Token:     token,
		}), nil

	case "bigquery":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		projectID := target.ServiceName
		if projectID == "" {
			projectID = target.Database
		}
		datasetID := ""
		if target.ServiceName != "" {
			datasetID = target.Database
		}
		return bigquery.NewConnector(bigquery.Config{
			TargetID:  target.ID,
			BaseURL:   target.SpecURL,
			ProjectID: projectID,
			DatasetID: datasetID,
			Token:     token,
		}), nil

	case "databricks", "unitycatalog":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return databricks.NewConnector(databricks.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Catalog:  target.Database,
			Token:    token,
		}), nil

	case "dynamodb":
		secretKey := target.Password
		if secretKey == "" && target.TokenEnv != "" {
			secretKey = os.Getenv(target.TokenEnv)
		}
		return dynamodb.NewConnector(dynamodb.Config{
			TargetID:  target.ID,
			BaseURL:   target.SpecURL,
			Host:      target.Host,
			Port:      target.Port,
			Region:    target.ServiceName,
			Database:  target.Database,
			AccessKey: target.User,
			SecretKey: secretKey,
		}), nil

	case "powerbi":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return powerbi.NewConnector(powerbi.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			GroupID:  target.ServiceName,
			Database: target.Database,
			Token:    token,
		}), nil

	case "tableau":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return tableau.NewConnector(tableau.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			SiteID:   target.ServiceName,
			Database: target.Database,
			Token:    token,
		}), nil

	case "looker":
		var token string
		if target.TokenEnv != "" {
			token = os.Getenv(target.TokenEnv)
		}
		return looker.NewConnector(looker.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Database: target.Database,
			Token:    token,
		}), nil

	case "loki":
		return loki.NewConnector(loki.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, TenantID: target.ServiceName, Auth: targetAuth(target),
		}), nil

	case "tempo":
		return tempo.NewConnector(tempo.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, TenantID: target.ServiceName, Auth: targetAuth(target),
		}), nil

	case "jaeger":
		return jaeger.NewConnector(jaeger.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "alertmanager":
		return alertmanager.NewConnector(alertmanager.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "graphite":
		return graphite.NewConnector(graphite.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "influxdb":
		return influxdb.NewConnector(influxdb.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "mimir":
		return mimir.NewConnector(mimir.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, TenantID: target.ServiceName, Auth: targetAuth(target),
		}), nil

	case "pyroscope":
		return pyroscope.NewConnector(pyroscope.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, TenantID: target.ServiceName, Auth: targetAuth(target),
		}), nil

	case "druid":
		return druid.NewConnector(druid.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "pinot":
		return pinot.NewConnector(pinot.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "questdb":
		return questdb.NewConnector(questdb.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "dremio":
		return dremio.NewConnector(dremio.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "databend":
		return databend.NewConnector(databend.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "couchbase":
		return couchbase.NewConnector(couchbase.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "salesforce":
		return salesforce.NewConnector(salesforce.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "bigtable":
		return bigtable.NewConnector(bigtable.Config{
			TargetID:   target.ID,
			Host:       target.Host,
			Port:       target.Port,
			ProjectID:  target.Database,
			InstanceID: target.ServiceName,
		}), nil

	case "hive":
		return hive.NewConnector(hive.Config{
			TargetID: target.ID,
			Host:     target.Host,
			Port:     target.Port,
			Database: target.Database,
			User:     target.User,
			Password: target.Password,
		}), nil

	case "glue":
		return glue.NewConnector(glue.Config{
			TargetID:  target.ID,
			BaseURL:   target.SpecURL,
			Host:      target.Host,
			Port:      target.Port,
			Region:    target.ServiceName,
			Database:  target.Database,
			AccessKey: target.User,
			SecretKey: target.Password,
		}), nil

	case "athena":
		return athena.NewConnector(athena.Config{
			TargetID:  target.ID,
			BaseURL:   target.SpecURL,
			Host:      target.Host,
			Port:      target.Port,
			Region:    target.ServiceName,
			Database:  target.Database,
			AccessKey: target.User,
			SecretKey: target.Password,
		}), nil

	case "vertica":
		return vertica.NewConnector(vertica.Config{
			TargetID: target.ID,
			Host:     target.Host,
			Port:     target.Port,
			Database: target.Database,
			User:     target.User,
			Password: target.Password,
		}), nil

	case "db2", "teradata", "exasol", "saphana":
		return cataloghttp.NewConnector(cataloghttp.Config{
			TargetID: target.ID, EngineName: target.Connector, DefaultPort: 8080,
			BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "redash":
		return redash.NewConnector(redash.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "lightdash":
		return lightdash.NewConnector(lightdash.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "rill":
		return rill.NewConnector(rill.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Port:     target.Port,
			Instance: target.Database,
			Auth:     targetAuth(target),
		}), nil

	case "qliksense", "qlikcloud", "quicksight", "mode", "domo", "microstrategy", "sigma", "hex", "omni", "ssrs":
		defPort := 443
		if target.Connector == "ssrs" {
			defPort = 80
		}
		return cataloghttp.NewConnector(cataloghttp.Config{
			TargetID: target.ID, EngineName: target.Connector, DefaultPort: defPort,
			BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "dagster":
		return dagster.NewConnector(dagster.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "flink":
		return flink.NewConnector(flink.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "kafkaconnect":
		return kafkaconnect.NewConnector(kafkaconnect.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "solr":
		return solr.NewConnector(solr.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "openlineage":
		return openlineage.NewConnector(openlineage.Config{
			TargetID: target.ID, BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	case "sftp":
		return sftp.NewConnector(sftp.Config{
			TargetID: target.ID, Host: target.Host, Port: target.Port,
			User: target.User, Password: target.Password, BasePath: target.Database,
		}), nil

	case "pubsub":
		proj := target.Database
		if proj == "" {
			proj = target.ServiceName
		}
		return pubsub.NewConnector(pubsub.Config{
			TargetID:  target.ID,
			BaseURL:   target.SpecURL,
			Host:      target.Host,
			Port:      target.Port,
			ProjectID: proj,
			Auth:      targetAuth(target),
		}), nil

	case "nifi":
		return nifi.NewConnector(nifi.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Port:     target.Port,
			Auth:     targetAuth(target),
		}), nil

	case "kinesis":
		return kinesis.NewConnector(kinesis.Config{
			TargetID:  target.ID,
			BaseURL:   target.SpecURL,
			Host:      target.Host,
			Port:      target.Port,
			Region:    target.ServiceName,
			Database:  target.Database,
			AccessKey: target.User,
			SecretKey: target.Password,
		}), nil

	case "sagemaker":
		return sagemaker.NewConnector(sagemaker.Config{
			TargetID:  target.ID,
			BaseURL:   target.SpecURL,
			Host:      target.Host,
			Port:      target.Port,
			Region:    target.ServiceName,
			Database:  target.Database,
			AccessKey: target.User,
			SecretKey: target.Password,
		}), nil

	case "atlas":
		return atlas.NewConnector(atlas.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Port:     target.Port,
			TypeName: target.Database,
			Auth:     targetAuth(target),
		}), nil

	case "amundsen":
		return amundsen.NewConnector(amundsen.Config{
			TargetID: target.ID,
			BaseURL:  target.SpecURL,
			Host:     target.Host,
			Port:     target.Port,
			Auth:     targetAuth(target),
		}), nil

	case "airbyte", "fivetran", "dbtcloud", "purview", "alation", "googledrive":
		ports := map[string]int{
			"airbyte": 8000,
		}
		defPort := ports[target.Connector]
		if defPort == 0 {
			defPort = 443
		}
		return cataloghttp.NewConnector(cataloghttp.Config{
			TargetID: target.ID, EngineName: target.Connector, DefaultPort: defPort,
			BaseURL: target.SpecURL, Host: target.Host, Port: target.Port,
			Database: target.Database, Auth: targetAuth(target),
		}), nil

	default:
		return nil, fmt.Errorf("unsupported connector type: %s", target.Connector)
	}
}

func targetAuth(target config.TargetConfig) restutil.AuthConfig {
	var token string
	if target.TokenEnv != "" {
		token = os.Getenv(target.TokenEnv)
	}
	return restutil.AuthConfig{
		User:       target.User,
		Password:   target.Password,
		AuthHeader: target.AuthHeader,
		Token:      token,
	}
}
