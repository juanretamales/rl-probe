package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

const (
	defaultDialTimeout = 10 * time.Second
	maxResponseBytes   = 8 * 1024 * 1024
)

// Config holds configuration for a read-only Kafka / Redpanda connector.
type Config struct {
	TargetID          string
	Host              string
	Port              int
	Database          string
	User              string
	Password          string `json:"-" yaml:"-"`
	SchemaRegistryURL string
}

type topicSummary struct {
	Name              string
	Partitions        int
	ReplicationFactor int
}

type clusterClient interface {
	Ping(ctx context.Context) error
	Brokers(ctx context.Context) (int, error)
	Topics(ctx context.Context) ([]topicSummary, error)
}

type kafkaClusterClient struct {
	cfg Config
}

func (k *kafkaClusterClient) dial(ctx context.Context) (*kafkago.Conn, error) {
	host := strings.TrimSpace(k.cfg.Host)
	if host == "" {
		return nil, domain.NewError(domain.ErrConfigurationError, "kafka host is required", nil)
	}
	port := k.cfg.Port
	if port <= 0 {
		port = 9092
	}
	addr := fmt.Sprintf("%s:%d", host, port)

	dialer := &kafkago.Dialer{
		Timeout:   defaultDialTimeout,
		DualStack: true,
	}
	if k.cfg.User != "" {
		dialer.SASLMechanism = plain.Mechanism{
			Username: k.cfg.User,
			Password: k.cfg.Password,
		}
	}

	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach kafka broker", nil)
	}
	return conn, nil
}

func (k *kafkaClusterClient) Ping(ctx context.Context) error {
	conn, err := k.dial(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.Brokers(); err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to query kafka brokers", nil)
	}
	return nil
}

func (k *kafkaClusterClient) Brokers(ctx context.Context) (int, error) {
	conn, err := k.dial(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	brokers, err := conn.Brokers()
	if err != nil {
		return 0, domain.NewError(domain.ErrQueryError, "failed to list kafka brokers", nil)
	}
	return len(brokers), nil
}

func (k *kafkaClusterClient) Topics(ctx context.Context) ([]topicSummary, error) {
	conn, err := k.dial(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	parts, err := conn.ReadPartitions()
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read kafka partitions", nil)
	}

	byTopic := make(map[string]*topicSummary)
	for _, p := range parts {
		if strings.HasPrefix(p.Topic, "__") || p.Topic == "_schemas" {
			continue
		}
		ts, ok := byTopic[p.Topic]
		if !ok {
			ts = &topicSummary{Name: p.Topic}
			byTopic[p.Topic] = ts
		}
		ts.Partitions++
		if len(p.Replicas) > ts.ReplicationFactor {
			ts.ReplicationFactor = len(p.Replicas)
		}
	}

	out := make([]topicSummary, 0, len(byTopic))
	for _, ts := range byTopic {
		out = append(out, *ts)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Connector implements connectors.Connector for Kafka / Redpanda (Read-Only V1).
type Connector struct {
	cfg        Config
	client     clusterClient
	httpClient *http.Client
}

// NewConnector creates a new read-only Kafka/Redpanda connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:        cfg,
		client:     &kafkaClusterClient{cfg: cfg},
		httpClient: &http.Client{Timeout: defaultDialTimeout},
	}
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "kafka"
}

// Connect verifies Kafka broker connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks broker reachability.
func (c *Connector) Ping(ctx context.Context) error {
	return c.client.Ping(ctx)
}

// Close releases HTTP client idle connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Kafka cluster metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	brokers, err := c.client.Brokers(ctx)
	if err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "kafka",
		Version: fmt.Sprintf("brokers:%d", brokers),
	}, nil
}

// DiscoverStructures returns one Structure (Type: "topic") per allowed Kafka topic.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	topics, err := c.client.Topics(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(topics))
	for _, t := range topics {
		if !filter.AllowsObject(dbName, "topics", t.Name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "topics",
			Name:     t.Name,
			Type:     "topic",
		})
	}
	return out, nil
}

// DiscoverFields returns partition/replication metadata and optional Schema Registry fields.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	topics, err := c.client.Topics(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, t := range topics {
		if !filter.AllowsObject(dbName, "topics", t.Name) {
			continue
		}
		partDesc := fmt.Sprintf("partitions=%d, replication_factor=%d", t.Partitions, t.ReplicationFactor)
		out = append(out,
			connectors.Field{
				Database:    dbName,
				Schema:      "topics",
				Table:       t.Name,
				Name:        "key",
				Type:        "bytes",
				Description: &partDesc,
				Nullable:    true,
			},
			connectors.Field{
				Database: dbName,
				Schema:   "topics",
				Table:    t.Name,
				Name:     "value",
				Type:     "bytes",
				Nullable: true,
			},
		)

		if fields := c.fetchSchemaRegistryFields(ctx, dbName, t.Name); len(fields) > 0 {
			out = append(out, fields...)
		}
	}
	return out, nil
}

func (c *Connector) fetchSchemaRegistryFields(ctx context.Context, dbName, topic string) []connectors.Field {
	sr := strings.TrimRight(strings.TrimSpace(c.cfg.SchemaRegistryURL), "/")
	if sr == "" {
		return nil
	}
	endpoint := fmt.Sprintf("%s/subjects/%s-value/versions/latest", sr, url.PathEscape(topic))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil
	}
	var srResp struct {
		Schema string `json:"schema"`
	}
	if err := json.Unmarshal(body, &srResp); err != nil || srResp.Schema == "" {
		return nil
	}
	var avro struct {
		Fields []struct {
			Name string `json:"name"`
			Type any    `json:"type"`
		} `json:"fields"`
	}
	if err := json.Unmarshal([]byte(srResp.Schema), &avro); err != nil {
		return nil
	}
	out := make([]connectors.Field, 0, len(avro.Fields))
	for _, f := range avro.Fields {
		if f.Name == "" {
			continue
		}
		out = append(out, connectors.Field{
			Database: dbName,
			Schema:   "topics",
			Table:    topic,
			Name:     "value." + f.Name,
			Type:     fmt.Sprintf("%v", f.Type),
		})
	}
	return out
}

// DiscoverStatistics returns partition counts per allowed Kafka topic.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	topics, err := c.client.Topics(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(topics))
	for _, t := range topics {
		if !filter.AllowsObject(dbName, "topics", t.Name) {
			continue
		}
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   "topics",
			Table:    t.Name,
			RowCount: int64(t.Partitions),
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
