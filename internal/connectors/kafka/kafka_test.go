package kafka

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

type mockClusterClient struct {
	brokers int
	topics  []topicSummary
	pingErr error
}

func (m *mockClusterClient) Ping(ctx context.Context) error          { return m.pingErr }
func (m *mockClusterClient) Brokers(ctx context.Context) (int, error) { return m.brokers, m.pingErr }
func (m *mockClusterClient) Topics(ctx context.Context) ([]topicSummary, error) {
	if m.pingErr != nil {
		return nil, m.pingErr
	}
	return m.topics, nil
}

func TestKafkaConnector_DiscoveryAndSchemaRegistry(t *testing.T) {
	srSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/subjects/orders.events-value/versions/latest" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"schema":"{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"}]}"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srSrv.Close()

	c := NewConnector(Config{Database: "redpanda-local", SchemaRegistryURL: srSrv.URL})
	c.client = &mockClusterClient{
		brokers: 1,
		topics: []topicSummary{
			{Name: "orders.events", Partitions: 3, ReplicationFactor: 1},
			{Name: "users.activity", Partitions: 3, ReplicationFactor: 1},
		},
	}

	ctx := context.Background()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "kafka" || meta.Version != "brokers:1" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	scope := map[string]any{"tables": []string{"orders.events"}}
	structs, err := c.DiscoverStructures(ctx, scope)
	if err != nil || len(structs) != 1 || structs[0].Name != "orders.events" || structs[0].Type != "topic" {
		t.Fatalf("unexpected structures: %+v (err=%v)", structs, err)
	}

	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 4 {
		t.Fatalf("expected 4 fields (key, value + 2 avro fields), got %+v (err=%v)", fields, err)
	}
	if fields[2].Name != "value.order_id" || fields[3].Name != "value.amount" {
		t.Fatalf("unexpected schema registry fields: %+v", fields)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 3 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestKafkaConnector_Unavailable(t *testing.T) {
	c := NewConnector(Config{Host: "127.0.0.1", Port: 19092})
	c.client = &mockClusterClient{
		pingErr: domain.NewError(domain.ErrConnectivityError, "broker down", nil),
	}
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrConnectivityError {
		t.Fatalf("expected ErrConnectivityError, got %v", err)
	}
}
