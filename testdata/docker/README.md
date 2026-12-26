# Entornos Docker Locales por Motor (`testdata/docker`)

Cada archivo `docker-compose.<motor>.yml` levanta **un único servicio aislado** para evitar saturar la memoria RAM durante pruebas locales e integración de `rl-probe`.

> Todas las credenciales definidas aquí son **exclusivamente para desarrollo local** en `127.0.0.1`.

## Uso rápido

Levantar solo el motor que necesitas probar:

```bash
docker compose -f testdata/docker/docker-compose.postgres.yml up -d
```

Detener y liberar RAM al terminar:

```bash
docker compose -f testdata/docker/docker-compose.postgres.yml down
```

Para borrar también los volúmenes de datos locales:

```bash
docker compose -f testdata/docker/docker-compose.postgres.yml down -v
```

## Motores disponibles

### Conectores ya implementados
| Archivo | Motor | Puerto local | Credenciales de prueba |
| :--- | :--- | :--- | :--- |
| `docker-compose.postgres.yml` | PostgreSQL 16 | `5432` | `rl_test` / `rl_test_pass` (DB: `rl_sample`) |
| `docker-compose.mysql.yml` | MySQL 8.0 | `3306` | `rl_test` / `rl_test_pass` (DB: `rl_sample`) |
| `docker-compose.mariadb.yml` | MariaDB 11 (Sakila) | `3307` | `rl_test` / `rl_test_pass` (DB: `rl_sample`) |
| `docker-compose.sqlserver.yml` | SQL Server 2022 | `1433` | `sa` / `LocalTestPass123!` |
| `docker-compose.oracle.yml` | Oracle Free 23 (`slim-faststart`) | `1521` | `system` / `LocalTestPass123!` (PDB: `FREEPDB1`) |
| `docker-compose.mongodb.yml` | MongoDB 7 | `27017` | `rl_test` / `rl_test_pass` (authSource: `admin`) |

### Alternativas locales para futuros conectores (sin nube paga)
| Archivo | Tecnología / Emula | Puerto local | Credenciales / Acceso |
| :--- | :--- | :--- | :--- |
| `docker-compose.minio.yml` | SeaweedFS (S3-compatible) | `9000` (API S3) | Sin auth local |
| `docker-compose.clickhouse.yml` | ClickHouse (OLAP / DW) | `8123` (HTTP), `9009` (Native) | `rl_test` / `rl_test_pass` (DB: `rl_sample`) |
| `docker-compose.redpanda.yml` | Redpanda (Kafka-compatible) | `19092` (Kafka), `18081` (Schema Registry) | Sin auth local |
| `docker-compose.qdrant.yml` | Qdrant (Vector DB / RAG) | `6333` (HTTP), `6334` (gRPC) | Sin auth local |
| `docker-compose.opensearch.yml` | OpenSearch (Search / Elasticsearch) | `9200` (HTTP) | Sin auth local (`256MB` heap) |
| `docker-compose.redis.yml` | Redis / Valkey (Key-Value) | `6379` (TCP) | Sin auth local |
| `docker-compose.trino.yml` | Trino / Presto (SQL federado / Lakehouse) | `8088` (HTTP) | Sin auth local (incluye catálogos `tpch` y `tpcds` de fábrica) |
| `docker-compose.azurite.yml` | Azurite (Azure Blob Storage) | `10000` (HTTP) | `devstoreaccount1` (key estándar local) |
| `docker-compose.airflow.yml` | Apache Airflow (Orquestación / DAGs) | `8089` (HTTP) | `airflow` / `airflow` (incluye DAGs de ejemplo) |
| `docker-compose.metabase.yml` | Metabase (BI / Dashboards) | `3000` (HTTP) | Setup inicial en UI (`Sample Database` incluido) |
| `docker-compose.prefect.yml` | Prefect 3 (Orquestación / Flows) | `4200` (HTTP) | Sin auth local |
| `docker-compose.iceberg.yml` | Apache Iceberg REST Catalog (Lakehouse) | `8181` (HTTP) | Sin auth local |
| `docker-compose.superset.yml` | Apache Superset (BI / Datasets / Dashboards) | `8087` (HTTP) | `admin` / `admin` |
| `docker-compose.grafana.yml` | Grafana (Observabilidad / Dashboards) | `3001` (HTTP) | `admin` / `admin` |
| `docker-compose.prometheus.yml` | Prometheus + Node Exporter | `9090` (Prom), `9100` (Exporter) | Sin auth local |
| `docker-compose.gcs.yml` | Fake GCS Server (Google Cloud Storage) | `4443` (HTTP) | Sin auth local |
| `docker-compose.neo4j.yml` | Neo4j 5 Community (Grafos) | `7474` (HTTP) | `neo4j` / `LocalTestPass123!` |
| `docker-compose.cassandra.yml` | Apache Cassandra 5 (Columnar) | `9042` (CQL) | Sin auth local (`512M` heap) |
| `docker-compose.rabbitmq.yml` | RabbitMQ 3 Management (Colas) | `5672` (AMQP), `15672` (HTTP) | `rl_test` / `rl_test_pass` |
| `docker-compose.nats.yml` | NATS JetStream (Mensajería) | `4222` (NATS), `8222` (HTTP) | Sin auth local |
| `docker-compose.celery.yml` | Celery + Flower (Colas Python) | `5555` (HTTP Flower) | Sin auth local (broker Redis) |
| `docker-compose.bigquery.yml` | BigQuery Emulator (GCP DW) | `9050` (HTTP) | Proyecto `local-bq` |
| `docker-compose.dynamodb.yml` | DynamoDB Local (AWS NoSQL) | `8001` (HTTP) | In-memory, cualquier key local |

## Datasets realistas precargados

* **PostgreSQL** (`init/postgres/01-pagila-sample.sql`): modelo **Pagila** (`film`, `actor`, `category`, `customer`, `rental`, `payment`, vistas, vista materializada en esquema `analytics`, enums, `jsonb`, FKs e índices).
* **MySQL** (`init/mysql/01-sakila-sample.sql`): modelo **Sakila** (`film`, `actor`, `category`, `customer`, `payment`, vista `film_list`, FKs).
* **SQL Server** (`init/sqlserver/01-adventureworks-sample.sql`): modelo **AdventureWorks** (esquemas `Production` y `Sales`, columnas calculadas, FKs y vista `Sales.vCustomerOrders`).
* **Oracle** (`init/oracle/01-sh-sample.sql`): modelo **Sales History (SH)** en `FREEPDB1` (usuario `rl_test`, tablas `channels`, `products`, `customers`, `sales` y vista `sales_summary_v`).
* **MongoDB** (`init/mongodb/01-mflix-sample.js`): modelo **sample_mflix** (`movies`, `users`, `theaters` con subdocumentos, arrays, GeoJSON e índices).
* **ClickHouse** (`init/clickhouse/01-ecommerce-olap.sql`): modelo OLAP de e-commerce y telemetría (`products`, `orders`, `web_events` con `MergeTree` particionado).
* **MinIO / Redpanda / Qdrant**: después de levantar el contenedor deseado, ejecuta:

```powershell
.\testdata\docker\seed-services.ps1 -Target minio   # o redpanda, qdrant, all
```
