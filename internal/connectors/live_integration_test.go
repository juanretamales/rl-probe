package connectors_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"testing"
	"time"

	"rl-probe/internal/config"
	"rl-probe/internal/server"

	gcpbt "cloud.google.com/go/bigtable"
	"github.com/beltran/gohive"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestLiveConnector runs real integration checks against a running local Docker container
// when RL_LIVE_CONNECTOR is set (e.g., redis, postgres, s3, qdrant, clickhouse, azure_blob, kafka, opensearch).
func TestLiveConnector(t *testing.T) {
	targetType := os.Getenv("RL_LIVE_CONNECTOR")
	if targetType == "" {
		t.Skip("set RL_LIVE_CONNECTOR to run live Docker integration test")
	}

	var targetCfg config.TargetConfig
	switch targetType {
	case "redis":
		targetCfg = config.TargetConfig{
			ID: "live-redis", Connector: "redis", Host: "127.0.0.1", Port: 6379,
		}
	case "postgres", "postgresql":
		targetCfg = config.TargetConfig{
			ID: "live-pg", Connector: "postgresql", Host: "127.0.0.1", Port: 5432,
			Database: "rl_sample", User: "rl_test", Password: "rl_test_pass",
		}
	case "s3":
		targetCfg = config.TargetConfig{
			ID: "live-s3", Connector: "s3", SpecURL: "http://127.0.0.1:9000", ServiceName: "us-east-1",
		}
	case "qdrant":
		targetCfg = config.TargetConfig{
			ID: "live-qdrant", Connector: "qdrant", Host: "127.0.0.1", Port: 6333,
		}
	case "clickhouse":
		targetCfg = config.TargetConfig{
			ID: "live-ch", Connector: "clickhouse", Host: "127.0.0.1", Port: 8123,
			Database: "rl_sample", User: "rl_test", Password: "rl_test_pass",
		}
	case "azure_blob":
		targetCfg = config.TargetConfig{
			ID: "live-az", Connector: "azure_blob",
			SpecURL:  "http://127.0.0.1:10000/devstoreaccount1",
			User:     "devstoreaccount1",
			Password: "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
		}
	case "kafka":
		targetCfg = config.TargetConfig{
			ID: "live-kafka", Connector: "kafka", Host: "127.0.0.1", Port: 19092, Database: "redpanda-local",
		}
	case "opensearch":
		targetCfg = config.TargetConfig{
			ID: "live-os", Connector: "opensearch", Host: "127.0.0.1", Port: 9200,
		}
	case "prefect":
		seedPrefect(t)
		targetCfg = config.TargetConfig{
			ID: "live-prefect", Connector: "prefect", Host: "127.0.0.1", Port: 4200,
		}
	case "iceberg_rest":
		seedIceberg(t)
		targetCfg = config.TargetConfig{
			ID: "live-iceberg", Connector: "iceberg_rest", Host: "127.0.0.1", Port: 8181, Database: "iceberg_local",
		}
	case "superset":
		targetCfg = config.TargetConfig{
			ID: "live-superset", Connector: "superset", Host: "127.0.0.1", Port: 8087, User: "admin", Password: "admin",
		}
	case "grafana":
		seedGrafana(t)
		targetCfg = config.TargetConfig{
			ID: "live-grafana", Connector: "grafana", Host: "127.0.0.1", Port: 3001, User: "admin", Password: "admin",
		}
	case "prometheus":
		targetCfg = config.TargetConfig{
			ID: "live-prom", Connector: "prometheus", Host: "127.0.0.1", Port: 9090,
		}
	case "exporter":
		targetCfg = config.TargetConfig{
			ID: "live-exporter", Connector: "exporter", Host: "127.0.0.1", Port: 9100,
		}
	case "gcs":
		seedGCS(t)
		targetCfg = config.TargetConfig{
			ID: "live-gcs", Connector: "gcs", Host: "127.0.0.1", Port: 4443,
		}
	case "mariadb":
		targetCfg = config.TargetConfig{
			ID: "live-mariadb", Connector: "mariadb", Host: "127.0.0.1", Port: 3307,
			Database: "rl_sample", User: "rl_test", Password: "rl_test_pass",
		}
	case "neo4j":
		seedNeo4j(t)
		targetCfg = config.TargetConfig{
			ID: "live-neo4j", Connector: "neo4j", Host: "127.0.0.1", Port: 7474,
			User: "neo4j", Password: "LocalTestPass123!",
		}
	case "cassandra":
		targetCfg = config.TargetConfig{
			ID: "live-cassandra", Connector: "cassandra", Host: "127.0.0.1", Port: 9042,
		}
	case "rabbitmq":
		seedRabbitMQ(t)
		targetCfg = config.TargetConfig{
			ID: "live-rabbitmq", Connector: "rabbitmq", Host: "127.0.0.1", Port: 15672,
			User: "rl_test", Password: "rl_test_pass",
		}
	case "nats":
		seedNATS(t)
		targetCfg = config.TargetConfig{
			ID: "live-nats", Connector: "nats", Host: "127.0.0.1", Port: 8222,
		}
	case "bigquery":
		seedBigQuery(t)
		targetCfg = config.TargetConfig{
			ID: "live-bq", Connector: "bigquery", SpecURL: "http://127.0.0.1:9050/bigquery/v2", ServiceName: "local-bq",
		}
	case "dynamodb":
		seedDynamoDB(t)
		targetCfg = config.TargetConfig{
			ID: "live-dynamo", Connector: "dynamodb", SpecURL: "http://127.0.0.1:8001",
			User: "local", Password: "local", ServiceName: "us-east-1",
		}
	case "trino":
		targetCfg = config.TargetConfig{
			ID: "live-trino", Connector: "trino", Host: "127.0.0.1", Port: 8088, Database: "tpch", User: "rl_probe",
		}
	case "celery":
		targetCfg = config.TargetConfig{
			ID: "live-celery", Connector: "celery", Host: "127.0.0.1", Port: 5555,
		}
	case "airflow":
		targetCfg = config.TargetConfig{
			ID: "live-airflow", Connector: "airflow", Host: "127.0.0.1", Port: 8089, User: "airflow", Password: "airflow",
		}
	case "metabase":
		seedMetabase(t)
		targetCfg = config.TargetConfig{
			ID: "live-metabase", Connector: "metabase", Host: "127.0.0.1", Port: 3000, User: "admin@rl.local", Password: "LocalTestPass123!",
		}
	case "loki":
		seedLoki(t)
		targetCfg = config.TargetConfig{
			ID: "live-loki", Connector: "loki", Host: "127.0.0.1", Port: 3100,
		}
	case "jaeger":
		seedJaeger(t)
		targetCfg = config.TargetConfig{
			ID: "live-jaeger", Connector: "jaeger", Host: "127.0.0.1", Port: 16686,
		}
	case "alertmanager":
		seedAlertmanager(t)
		targetCfg = config.TargetConfig{
			ID: "live-alertmanager", Connector: "alertmanager", Host: "127.0.0.1", Port: 9093,
		}
	case "influxdb":
		t.Setenv("RL_INFLUX_TOKEN", "rl-local-influx-token")
		targetCfg = config.TargetConfig{
			ID: "live-influxdb", Connector: "influxdb", Host: "127.0.0.1", Port: 8086, TokenEnv: "RL_INFLUX_TOKEN",
		}
	case "questdb":
		seedQuestDB(t)
		targetCfg = config.TargetConfig{
			ID: "live-questdb", Connector: "questdb", Host: "127.0.0.1", Port: 9000,
		}
	case "solr":
		seedSolr(t)
		targetCfg = config.TargetConfig{
			ID: "live-solr", Connector: "solr", Host: "127.0.0.1", Port: 8983,
		}
	case "flink":
		targetCfg = config.TargetConfig{
			ID: "live-flink", Connector: "flink", Host: "127.0.0.1", Port: 8081,
		}
	case "databricks", "unitycatalog":
		targetCfg = config.TargetConfig{
			ID: "live-" + targetType, Connector: targetType, SpecURL: "http://127.0.0.1:8080",
		}
	case "pyroscope":
		targetCfg = config.TargetConfig{
			ID: "live-pyroscope", Connector: "pyroscope", Host: "127.0.0.1", Port: 4040,
		}
	case "graphite":
		targetCfg = config.TargetConfig{
			ID: "live-graphite", Connector: "graphite", Host: "127.0.0.1", Port: 8085,
		}
	case "timescale":
		targetCfg = config.TargetConfig{
			ID: "live-timescale", Connector: "timescale", Host: "127.0.0.1", Port: 5433,
			Database: "rl_sample", User: "rl_test", Password: "rl_test_pass",
		}
	case "cockroach":
		targetCfg = config.TargetConfig{
			ID: "live-cockroach", Connector: "cockroach", Host: "127.0.0.1", Port: 26257,
			Database: "defaultdb", User: "root",
		}
	case "databend":
		targetCfg = config.TargetConfig{
			ID: "live-databend", Connector: "databend", Host: "127.0.0.1", Port: 8000, User: "root",
		}
	case "couchbase":
		targetCfg = config.TargetConfig{
			ID: "live-couchbase", Connector: "couchbase", Host: "127.0.0.1", Port: 8091,
			User: "rl_admin", Password: "LocalTestPass123!",
		}
	case "tempo":
		targetCfg = config.TargetConfig{
			ID: "live-tempo", Connector: "tempo", Host: "127.0.0.1", Port: 3200,
		}
	case "mimir":
		targetCfg = config.TargetConfig{
			ID: "live-mimir", Connector: "mimir", Host: "127.0.0.1", Port: 8084,
		}
	case "kafkaconnect":
		targetCfg = config.TargetConfig{
			ID: "live-kc", Connector: "kafkaconnect", Host: "127.0.0.1", Port: 8083,
		}
	case "openlineage":
		seedOpenLineage(t)
		targetCfg = config.TargetConfig{
			ID: "live-ol", Connector: "openlineage", Host: "127.0.0.1", Port: 5000,
		}
	case "duckdb":
		dbPath := os.Getenv("RL_DUCKDB_FILE")
		if dbPath == "" {
			dbPath = "/tmp/rl_sample.duckdb"
		}
		targetCfg = config.TargetConfig{
			ID: "live-duckdb", Connector: "duckdb", SpecFile: dbPath, Database: "rl_sample",
		}
	case "starrocks":
		targetCfg = config.TargetConfig{
			ID: "live-starrocks", Connector: "starrocks", Host: "127.0.0.1", Port: 9030,
			Database: "rl_sample", User: "root",
		}
	case "pinot":
		targetCfg = config.TargetConfig{
			ID: "live-pinot", Connector: "pinot", Host: "127.0.0.1", Port: 9000,
		}
	case "dremio":
		tok := seedDremio(t)
		t.Setenv("RL_DREMIO_TOKEN", "_dremio"+tok)
		targetCfg = config.TargetConfig{
			ID: "live-dremio", Connector: "dremio", Host: "127.0.0.1", Port: 9047,
			AuthHeader: "Authorization", TokenEnv: "RL_DREMIO_TOKEN",
		}
	case "dagster":
		targetCfg = config.TargetConfig{
			ID: "live-dagster", Connector: "dagster", Host: "127.0.0.1", Port: 3002,
		}
	case "redash":
		t.Setenv("RL_REDASH_KEY", "rl_redash_api_key")
		targetCfg = config.TargetConfig{
			ID: "live-redash", Connector: "redash", Host: "127.0.0.1", Port: 5001, TokenEnv: "RL_REDASH_KEY",
		}
	case "druid":
		targetCfg = config.TargetConfig{
			ID: "live-druid", Connector: "druid", Host: "127.0.0.1", Port: 8081,
		}
	case "lightdash":
		tok := seedLightdash(t)
		t.Setenv("RL_LIGHTDASH_TOKEN", tok)
		targetCfg = config.TargetConfig{
			ID: "live-lightdash", Connector: "lightdash", Host: "127.0.0.1", Port: 8082, TokenEnv: "RL_LIGHTDASH_TOKEN",
		}
	case "sftp":
		targetCfg = config.TargetConfig{
			ID: "live-sftp", Connector: "sftp", Host: "127.0.0.1", Port: 2222,
			User: "rl_test", Password: "rl_test_pass", Database: "/upload",
		}
	case "pubsub":
		seedPubSub(t)
		targetCfg = config.TargetConfig{
			ID: "live-pubsub", Connector: "pubsub", Host: "127.0.0.1", Port: 8085,
			Database: "local-gcp",
		}
	case "nifi":
		targetCfg = config.TargetConfig{
			ID: "live-nifi", Connector: "nifi", Host: "127.0.0.1", Port: 8080,
		}
	case "bigtable":
		seedBigtable(t)
		targetCfg = config.TargetConfig{
			ID: "live-bigtable", Connector: "bigtable", Host: "127.0.0.1", Port: 8086,
			Database: "local-gcp", ServiceName: "local-instance",
		}
	case "kinesis":
		seedKinesis(t)
		targetCfg = config.TargetConfig{
			ID: "live-kinesis", Connector: "kinesis", Host: "127.0.0.1", Port: 4566,
			ServiceName: "us-east-1", User: "test", Password: "test",
		}
	case "rill":
		targetCfg = config.TargetConfig{
			ID: "live-rill", Connector: "rill", Host: "127.0.0.1", Port: 9009,
			Database: "default",
		}
	case "singlestore":
		targetCfg = config.TargetConfig{
			ID: "live-singlestore", Connector: "singlestore", Host: "127.0.0.1", Port: 3306,
			Database: "rl_sample", User: "root", Password: "rl_test_pass",
		}
	case "hive":
		seedHive(t)
		targetCfg = config.TargetConfig{
			ID: "live-hive", Connector: "hive", Host: "127.0.0.1", Port: 10000,
			Database: "rl_sample", User: "hive",
		}
	case "glue":
		seedGlue(t)
		targetCfg = config.TargetConfig{
			ID: "live-glue", Connector: "glue", Host: "127.0.0.1", Port: 5000,
			ServiceName: "us-east-1", Database: "analytics", User: "test", Password: "test",
		}
	case "athena":
		seedGlue(t)
		targetCfg = config.TargetConfig{
			ID: "live-athena", Connector: "athena", Host: "127.0.0.1", Port: 5000,
			ServiceName: "us-east-1", Database: "analytics", User: "test", Password: "test",
		}
	case "sagemaker":
		seedSageMaker(t)
		targetCfg = config.TargetConfig{
			ID: "live-sagemaker", Connector: "sagemaker", Host: "127.0.0.1", Port: 5000,
			ServiceName: "us-east-1", User: "test", Password: "test",
		}
	case "doris":
		targetCfg = config.TargetConfig{
			ID: "live-doris", Connector: "doris", Host: "127.0.0.1", Port: 9030,
			Database: "rl_sample", User: "root",
		}
	case "vertica":
		targetCfg = config.TargetConfig{
			ID: "live-vertica", Connector: "vertica", Host: "127.0.0.1", Port: 5433,
			Database: "VMart", User: "dbadmin",
		}
	case "atlas":
		targetCfg = config.TargetConfig{
			ID: "live-atlas", Connector: "atlas", Host: "127.0.0.1", Port: 21000,
			User: "admin", Password: "admin",
		}
	case "greenplum":
		targetCfg = config.TargetConfig{
			ID: "live-greenplum", Connector: "greenplum", Host: "127.0.0.1", Port: 5432,
			Database: "postgres", User: "gpadmin", Password: "gparray",
		}
	case "amundsen":
		seedAmundsen(t)
		targetCfg = config.TargetConfig{
			ID: "live-amundsen", Connector: "amundsen", Host: "127.0.0.1", Port: 5002,
		}
	default:
		t.Fatalf("unsupported RL_LIVE_CONNECTOR: %s", targetType)
	}

	factory := server.NewConnectorFactoryWithOptions(true)
	conn, err := factory.Create(targetCfg)
	if err != nil {
		t.Fatalf("factory.Create(%s) failed: %v", targetType, err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Connect(%s) failed: %v", targetType, err)
	}
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("Ping(%s) failed: %v", targetType, err)
	}
	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil || meta == nil || meta.Name == "" {
		t.Fatalf("DiscoverMetadata(%s) failed: meta=%+v, err=%v", targetType, meta, err)
	}
	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures(%s) failed: err=%v", targetType, err)
	}
	if len(structs) == 0 && targetType != "azure_blob" && targetType != "celery" && targetType != "superset" && targetType != "flink" && targetType != "pyroscope" && targetType != "graphite" && targetType != "databend" && targetType != "mimir" && targetType != "kafkaconnect" && targetType != "dremio" && targetType != "redash" && targetType != "druid" && targetType != "lightdash" {
		t.Fatalf("DiscoverStructures(%s) returned 0 structures", targetType)
	}
	fields, err := conn.DiscoverFields(ctx, nil)
	if err != nil || (len(fields) == 0 && targetType != "azure_blob" && targetType != "celery" && targetType != "superset" && targetType != "flink" && targetType != "pyroscope" && targetType != "graphite" && targetType != "databend" && targetType != "mimir" && targetType != "tempo" && targetType != "kafkaconnect" && targetType != "dremio" && targetType != "redash" && targetType != "druid" && targetType != "lightdash") {
		t.Fatalf("DiscoverFields(%s) failed or empty: len=%d, err=%v", targetType, len(fields), err)
	}
	stats, err := conn.DiscoverStatistics(ctx, nil)
	if err != nil || (len(stats) == 0 && targetType != "azure_blob" && targetType != "celery" && targetType != "superset" && targetType != "flink" && targetType != "pyroscope" && targetType != "graphite" && targetType != "databend" && targetType != "mimir" && targetType != "kafkaconnect" && targetType != "dremio" && targetType != "redash" && targetType != "druid" && targetType != "lightdash") {
		t.Fatalf("DiscoverStatistics(%s) failed or empty: len=%d, err=%v", targetType, len(stats), err)
	}
	t.Logf("[%s] PASS: meta=%+v, structures=%d, fields=%d, stats=%d",
		targetType, meta, len(structs), len(fields), len(stats))
}

func seedIceberg(t *testing.T) {
	t.Helper()
	nsReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:8181/v1/namespaces",
		bytes.NewBufferString(`{"namespace":["lakehouse"]}`))
	nsReq.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(nsReq); err == nil {
		resp.Body.Close()
	}

	tblReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:8181/v1/namespaces/lakehouse/tables",
		bytes.NewBufferString(`{
			"name": "orders",
			"schema": {
				"type": "struct",
				"fields": [
					{"id": 1, "name": "order_id", "required": true, "type": "long"},
					{"id": 2, "name": "amount", "required": false, "type": "double"}
				]
			}
		}`))
	tblReq.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(tblReq); err == nil {
		resp.Body.Close()
	}
}

func seedDynamoDB(t *testing.T) {
	t.Helper()
	// DynamoDB Local accepts unsigned or SigV4 requests; use simple CreateTable call.
	body := `{
		"TableName": "rl_orders",
		"AttributeDefinitions": [
			{"AttributeName": "order_id", "AttributeType": "S"},
			{"AttributeName": "created_at", "AttributeType": "N"}
		],
		"KeySchema": [
			{"AttributeName": "order_id", "KeyType": "HASH"},
			{"AttributeName": "created_at", "KeyType": "RANGE"}
		],
		"BillingMode": "PAY_PER_REQUEST"
	}`
	req, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:8001/", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.CreateTable")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=local/20261226/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000")
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
	}
}

func seedGCS(t *testing.T) {
	t.Helper()
	bReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:4443/storage/v1/b?project=local",
		bytes.NewBufferString(`{"name":"raw-gcs"}`))
	bReq.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(bReq); err == nil {
		resp.Body.Close()
	}
	oReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:4443/upload/storage/v1/b/raw-gcs/o?uploadType=media&name=sales/orders.csv",
		bytes.NewBufferString("id,amount\n1,99.50\n"))
	oReq.Header.Set("Content-Type", "text/csv")
	if resp, err := http.DefaultClient.Do(oReq); err == nil {
		resp.Body.Close()
	}
}

func seedNeo4j(t *testing.T) {
	t.Helper()
	stmt := `MERGE (c:Customer {email: 'ana@example.org', tier: 'gold'}) MERGE (o:Order {id: 'ORD-1001', total: 179.40}) MERGE (c)-[:PLACED]->(o)`
	body := fmt.Sprintf(`{"statements":[{"statement":%q}]}`, stmt)
	req, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:7474/db/neo4j/tx/commit", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth("neo4j", "LocalTestPass123!")
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
	}
}

func seedGrafana(t *testing.T) {
	t.Helper()
	dsReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:3001/api/datasources",
		bytes.NewBufferString(`{"name":"Prometheus-Local","type":"prometheus","url":"http://localhost:9090","access":"proxy","isDefault":true}`))
	dsReq.Header.Set("Content-Type", "application/json")
	dsReq.SetBasicAuth("admin", "admin")
	if resp, err := http.DefaultClient.Do(dsReq); err == nil {
		resp.Body.Close()
	}

	dashReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:3001/api/dashboards/db",
		bytes.NewBufferString(`{
			"dashboard": {
				"title": "Node Exporter Metrics",
				"panels": [
					{"id": 1, "title": "CPU Usage", "type": "timeseries"},
					{"id": 2, "title": "Memory Free", "type": "gauge"}
				]
			},
			"overwrite": true
		}`))
	dashReq.Header.Set("Content-Type", "application/json")
	dashReq.SetBasicAuth("admin", "admin")
	if resp, err := http.DefaultClient.Do(dashReq); err == nil {
		resp.Body.Close()
	}
}

func seedPrefect(t *testing.T) {
	t.Helper()
	flReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:4200/api/flows/",
		bytes.NewBufferString(`{"name":"sync-catalog","tags":["prod"]}`))
	flReq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(flReq)
	if err != nil {
		t.Fatalf("prefect seed flow: %v", err)
	}
	defer resp.Body.Close()

	var flowID string
	var fl map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&fl); err == nil {
		flowID, _ = fl["id"].(string)
	}
	if flowID != "" {
		depBody := fmt.Sprintf(`{
			"name": "nightly-sync",
			"flow_id": %q,
			"description": "Nightly catalog sync",
			"parameter_openapi_schema": {
				"type": "object",
				"required": ["env"],
				"properties": {"env": {"type": "string"}}
			}
		}`, flowID)
		depReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:4200/api/deployments/", bytes.NewBufferString(depBody))
		depReq.Header.Set("Content-Type", "application/json")
		if dResp, err := http.DefaultClient.Do(depReq); err == nil {
			dResp.Body.Close()
		}
	}
}

func seedRabbitMQ(t *testing.T) {
	t.Helper()
	exReq, _ := http.NewRequest(http.MethodPut, "http://127.0.0.1:15672/api/exchanges/%2f/domain.events",
		bytes.NewBufferString(`{"type":"topic","durable":true}`))
	exReq.Header.Set("Content-Type", "application/json")
	exReq.SetBasicAuth("rl_test", "rl_test_pass")
	if resp, err := http.DefaultClient.Do(exReq); err == nil {
		resp.Body.Close()
	}

	qReq, _ := http.NewRequest(http.MethodPut, "http://127.0.0.1:15672/api/queues/%2f/orders.created",
		bytes.NewBufferString(`{"durable":true}`))
	qReq.Header.Set("Content-Type", "application/json")
	qReq.SetBasicAuth("rl_test", "rl_test_pass")
	if resp, err := http.DefaultClient.Do(qReq); err == nil {
		resp.Body.Close()
	}
}

func seedNATS(t *testing.T) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", "127.0.0.1:4222", 5*time.Second)
	if err != nil {
		t.Fatalf("nats dial seed: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 1024)
	_, _ = conn.Read(buf) // INFO

	payload := `{"name":"ORDERS","subjects":["orders.>"],"storage":"memory"}`
	msg := fmt.Sprintf("CONNECT {\"verbose\":false,\"pedantic\":false}\r\nSUB _INBOX.1 1\r\nPUB $JS.API.STREAM.CREATE.ORDERS _INBOX.1 %d\r\n%s\r\n", len(payload), payload)
	_, _ = conn.Write([]byte(msg))
	n, _ := conn.Read(buf)
	t.Logf("seedNATS reply: %q", string(buf[:n]))
	_, _ = conn.Write([]byte("PUB orders.created 14\r\n{\"id\":\"ord-1\"}\r\n"))
	time.Sleep(400 * time.Millisecond)
}

func seedBigQuery(t *testing.T) {
	t.Helper()
	dsReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:9050/bigquery/v2/projects/local-bq/datasets",
		bytes.NewBufferString(`{"datasetReference":{"projectId":"local-bq","datasetId":"analytics"}}`))
	dsReq.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(dsReq); err == nil {
		resp.Body.Close()
	}

	tblReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:9050/bigquery/v2/projects/local-bq/datasets/analytics/tables",
		bytes.NewBufferString(`{
			"tableReference": {"projectId": "local-bq", "datasetId": "analytics", "tableId": "orders"},
			"schema": {
				"fields": [
					{"name": "order_id", "type": "INT64", "mode": "REQUIRED"},
					{"name": "total", "type": "FLOAT64", "mode": "NULLABLE"}
				]
			}
		}`))
	tblReq.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(tblReq); err == nil {
		resp.Body.Close()
	}
}

func seedMetabase(t *testing.T) {
	t.Helper()
	resp, err := http.Get("http://127.0.0.1:3000/api/session/properties")
	if err != nil {
		t.Fatalf("metabase properties: %v", err)
	}
	defer resp.Body.Close()
	var props struct {
		SetupToken string `json:"setup-token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&props); err != nil {
		t.Fatalf("metabase decode properties: %v", err)
	}
	if props.SetupToken == "" {
		return
	}
	payload := fmt.Sprintf(`{"token":%q,"user":{"first_name":"Admin","last_name":"User","email":"admin@rl.local","password":"LocalTestPass123!"},"prefs":{"site_name":"RL Local","allow_tracking":false}}`, props.SetupToken)
	req, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:3000/api/setup", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json")
	sresp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("metabase setup post: %v", err)
	}
	defer sresp.Body.Close()
	if sresp.StatusCode < 200 || sresp.StatusCode >= 300 {
		t.Fatalf("metabase setup returned HTTP %d", sresp.StatusCode)
	}
}

func seedLoki(t *testing.T) {
	t.Helper()
	ts := fmt.Sprintf("%d", time.Now().UnixNano())
	payload := fmt.Sprintf(`{"streams":[{"stream":{"job":"rl-probe-test","level":"info"},"values":[[%q,"hello from rl-probe"]]}]}`, ts)
	req, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:3100/loki/api/v1/push", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
	}
	time.Sleep(500 * time.Millisecond)
}

func seedJaeger(t *testing.T) {
	t.Helper()
	ts := time.Now().UnixMicro()
	payload := fmt.Sprintf(`[{"traceId":"0123456789abcdef0123456789abcdef","id":"0123456789abcdef","name":"GET /catalog","timestamp":%d,"duration":1500,"localEndpoint":{"serviceName":"rl-catalog-api"}}]`, ts)
	req, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:9411/api/v2/spans", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
	}
	time.Sleep(500 * time.Millisecond)
}

func seedAlertmanager(t *testing.T) {
	t.Helper()
	payload := `[{"labels":{"alertname":"HighLatency","severity":"warning"}}]`
	req, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:9093/api/v2/alerts", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
	}
}

func seedQuestDB(t *testing.T) {
	t.Helper()
	resp, err := http.Get("http://127.0.0.1:9000/exec?query=CREATE+TABLE+IF+NOT+EXISTS+trips+(ts+TIMESTAMP,+fare+DOUBLE)+TIMESTAMP(ts)")
	if err == nil {
		resp.Body.Close()
	}
}

func seedSolr(t *testing.T) {
	t.Helper()
	payload := `{"add-field":{"name":"title","type":"text_general","stored":true}}`
	req, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:8983/solr/rl_core/schema", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
	}
}

func seedOpenLineage(t *testing.T) {
	t.Helper()
	nsReq, _ := http.NewRequest(http.MethodPut, "http://127.0.0.1:5000/api/v1/namespaces/rl_prod", bytes.NewBufferString(`{"ownerName":"rl-probe"}`))
	nsReq.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(nsReq); err == nil {
		resp.Body.Close()
	}
	srcReq, _ := http.NewRequest(http.MethodPut, "http://127.0.0.1:5000/api/v1/sources/rl_pg", bytes.NewBufferString(`{"type":"POSTGRESQL","connectionUrl":"jdbc:postgresql://localhost:5432/rl"}`))
	srcReq.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(srcReq); err == nil {
		resp.Body.Close()
	}
	dsReq, _ := http.NewRequest(http.MethodPut, "http://127.0.0.1:5000/api/v1/namespaces/rl_prod/datasets/public.orders", bytes.NewBufferString(`{"type":"DB_TABLE","physicalName":"public.orders","sourceName":"rl_pg","fields":[{"name":"order_id","type":"BIGINT"},{"name":"amount","type":"DECIMAL"}]}`))
	dsReq.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(dsReq); err == nil {
		resp.Body.Close()
	}
}

func seedDremio(t *testing.T) string {
	t.Helper()
	bootReq, _ := http.NewRequest(http.MethodPut, "http://127.0.0.1:9047/apiv2/bootstrap/firstuser",
		bytes.NewBufferString(`{"userName":"rl_admin","firstName":"RL","lastName":"Admin","email":"admin@rl.local","password":"LocalTestPass123!"}`))
	bootReq.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(bootReq); err == nil {
		resp.Body.Close()
	}
	loginReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:9047/apiv2/login",
		bytes.NewBufferString(`{"userName":"rl_admin","password":"LocalTestPass123!"}`))
	loginReq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(loginReq)
	if err != nil {
		t.Fatalf("dremio login: %v", err)
	}
	defer resp.Body.Close()
	var out struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("dremio decode login: %v", err)
	}
	return out.Token
}

func seedLightdash(t *testing.T) string {
	t.Helper()
	jar, _ := cookiejar.New(nil)
	client := &http.Client{Jar: jar}

	regReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:8082/api/v1/user",
		bytes.NewBufferString(`{"firstName":"RL","lastName":"Admin","email":"admin@rl.local","password":"LocalTestPass123!"}`))
	regReq.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(regReq)
	if err != nil {
		t.Fatalf("lightdash register: %v", err)
	}
	regBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.Fatalf("lightdash register returned HTTP %d: %s", resp.StatusCode, string(regBody))
	}

	orgReq, _ := http.NewRequest(http.MethodPut, "http://127.0.0.1:8082/api/v1/org",
		bytes.NewBufferString(`{"name":"RL Org"}`))
	orgReq.Header.Set("Content-Type", "application/json")
	oresp, oerr := client.Do(orgReq)
	if oerr != nil {
		t.Fatalf("lightdash org: %v", oerr)
	}
	orgBody, _ := io.ReadAll(oresp.Body)
	oresp.Body.Close()
	if oresp.StatusCode < 200 || oresp.StatusCode >= 300 {
		t.Fatalf("lightdash org returned HTTP %d: %s", oresp.StatusCode, string(orgBody))
	}

	patReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:8082/api/v1/user/me/personal-access-tokens",
		bytes.NewBufferString(`{"description":"rl-probe-test","autoGenerated":false,"expiresAt":null}`))
	patReq.Header.Set("Content-Type", "application/json")
	patResp, err := client.Do(patReq)
	if err != nil {
		t.Fatalf("lightdash pat: %v", err)
	}
	defer patResp.Body.Close()
	if patResp.StatusCode < 200 || patResp.StatusCode >= 300 {
		patBody, _ := io.ReadAll(patResp.Body)
		t.Fatalf("lightdash pat returned HTTP %d: %s", patResp.StatusCode, string(patBody))
	}
	var out struct {
		Results struct {
			Token string `json:"token"`
		} `json:"results"`
	}
	if err := json.NewDecoder(patResp.Body).Decode(&out); err != nil {
		t.Fatalf("lightdash decode pat: %v", err)
	}
	if out.Results.Token == "" {
		t.Fatalf("lightdash pat token is empty")
	}
	return out.Results.Token
}

func seedPubSub(t *testing.T) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	put := func(url, body string) {
		req, err := http.NewRequest(http.MethodPut, url, bytes.NewBufferString(body))
		if err != nil {
			t.Fatalf("pubsub req %s: %v", url, err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("pubsub do %s: %v", url, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("pubsub %s returned HTTP %d: %s", url, resp.StatusCode, string(b))
		}
	}
	put("http://127.0.0.1:8085/v1/projects/local-gcp/topics/orders-events", `{}`)
	put("http://127.0.0.1:8085/v1/projects/local-gcp/subscriptions/orders-sub", `{"topic":"projects/local-gcp/topics/orders-events"}`)
}

func seedBigtable(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := grpc.NewClient("127.0.0.1:8086", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("bigtable seed dial: %v", err)
	}
	defer conn.Close()
	admin, err := gcpbt.NewAdminClient(ctx, "local-gcp", "local-instance", option.WithGRPCConn(conn))
	if err != nil {
		t.Fatalf("bigtable seed admin: %v", err)
	}
	defer admin.Close()
	_ = admin.CreateTable(ctx, "events")
	_ = admin.CreateColumnFamily(ctx, "events", "meta")
	_ = admin.CreateColumnFamily(ctx, "events", "payload")
}

func seedKinesis(t *testing.T) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:4566/",
		bytes.NewBufferString(`{"StreamName":"clickstream-events","ShardCount":1}`))
	if err != nil {
		t.Fatalf("kinesis seed req: %v", err)
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "Kinesis_20131202.CreateStream")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("kinesis seed do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("kinesis CreateStream returned HTTP %d: %s", resp.StatusCode, string(b))
	}
}

func seedHive(t *testing.T) {
	t.Helper()
	hcfg := gohive.NewConnectConfiguration()
	hcfg.Service = "hive"
	hcfg.Username = "hive"
	conn, err := gohive.Connect("127.0.0.1", 10000, "NONE", hcfg)
	if err != nil {
		t.Fatalf("hive seed connect: %v", err)
	}
	defer conn.Close()
	cur := conn.Cursor()
	defer cur.Close()
	ctx := context.Background()
	for _, stmt := range []string{
		"CREATE DATABASE IF NOT EXISTS rl_sample",
		"CREATE TABLE IF NOT EXISTS rl_sample.orders (id BIGINT, customer STRING, total DOUBLE)",
		"INSERT INTO rl_sample.orders VALUES (1, 'Alice', 42.5), (2, 'Bob', 18.0)",
	} {
		cur.Exec(ctx, stmt)
		if cur.Err != nil {
			t.Fatalf("hive seed %q: %v", stmt, cur.Err)
		}
	}
}

func postMotoAWS(t *testing.T, target, body string) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:5000/", bytes.NewBufferString(body))
	if err != nil {
		t.Fatalf("moto req %s: %v", target, err)
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", target)
	svc := "glue"
	if bytes.HasPrefix([]byte(target), []byte("SageMaker.")) {
		svc = "sagemaker"
	}
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261227/us-east-1/"+svc+"/aws4_request, SignedHeaders=host, Signature=test")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("moto do %s: %v", target, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		if !bytes.Contains(b, []byte("AlreadyExists")) {
			t.Fatalf("moto %s returned HTTP %d: %s", target, resp.StatusCode, string(b))
		}
	}
}

func seedGlue(t *testing.T) {
	t.Helper()
	postMotoAWS(t, "AWSGlue.CreateDatabase", `{"DatabaseInput":{"Name":"analytics"}}`)
	postMotoAWS(t, "AWSGlue.CreateTable", `{"DatabaseName":"analytics","TableInput":{"Name":"events","TableType":"EXTERNAL_TABLE","Parameters":{"numRows":"42"},"StorageDescriptor":{"Columns":[{"Name":"id","Type":"bigint"},{"Name":"event","Type":"string"}]},"PartitionKeys":[{"Name":"dt","Type":"string"}]}}`)
}

func seedSageMaker(t *testing.T) {
	t.Helper()
	postMotoAWS(t, "SageMaker.CreateModel", `{"ModelName":"churn-xgb","ExecutionRoleArn":"arn:aws:iam::123456789012:role/sm-role","PrimaryContainer":{"Image":"123456789012.dkr.ecr.us-east-1.amazonaws.com/xgb:latest"}}`)
	postMotoAWS(t, "SageMaker.CreateFeatureGroup", `{"FeatureGroupName":"user-features","RecordIdentifierFeatureName":"user_id","EventTimeFeatureName":"event_time","FeatureDefinitions":[{"FeatureName":"user_id","FeatureType":"Integral"},{"FeatureName":"event_time","FeatureType":"String"}],"OfflineStoreConfig":{"S3StorageConfig":{"S3Uri":"s3://test-bucket/offline"}}}`)
}

func seedAmundsen(t *testing.T) {
	t.Helper()
	cypher := `MERGE (db:Database {key:'database://postgres', name:'postgres'})
MERGE (cl:Cluster {key:'postgres://gold', name:'gold'})
MERGE (sc:Schema {key:'postgres://gold.public', name:'public'})
MERGE (tbl:Table {key:'postgres://gold.public/orders', name:'orders'})
SET tbl.popular_score = 100
MERGE (c1:Column {key:'postgres://gold.public/orders/id', name:'id', col_type:'bigint', sort_order:0})
MERGE (c2:Column {key:'postgres://gold.public/orders/total', name:'total', col_type:'double', sort_order:1})
MERGE (db)-[:CLUSTER]->(cl)-[:SCHEMA]->(sc)-[:TABLE]->(tbl)
MERGE (tbl)-[:COLUMN]->(c1)
MERGE (tbl)-[:COLUMN]->(c2)
WITH tbl
UNWIND range(1, 12) AS i
MERGE (u:User {key:'user' + toString(i) + '@example.com', email:'user' + toString(i) + '@example.com'})
MERGE (tbl)-[:READ_BY {read_count: 100}]->(u)`
	payload, _ := json.Marshal(map[string]any{
		"statements": []map[string]any{{"statement": cypher}},
	})
	req, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:7474/db/neo4j/tx/commit", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("amundsen seed req: %v", err)
	}
	req.SetBasicAuth("neo4j", "test")
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("amundsen seed do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("amundsen neo4j HTTP %d: %s", resp.StatusCode, string(b))
	}
}
