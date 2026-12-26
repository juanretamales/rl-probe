package rabbitmq

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"rl-probe/internal/domain"
)

func TestRabbitMQConnector_DiscoveryAndScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != "rl_test" || p != "rl_test_pass" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/overview":
			_, _ = w.Write([]byte(`{"rabbitmq_version":"3.13.7"}`))
		case "/api/queues":
			_, _ = w.Write([]byte(`[
				{"name":"orders.created","vhost":"/","durable":true,"type":"quorum","messages":12,"memory":32768,"consumers":2}
			]`))
		case "/api/exchanges":
			_, _ = w.Write([]byte(`[
				{"name":"amq.direct","vhost":"/","type":"direct"},
				{"name":"domain.events","vhost":"/","type":"topic"}
			]`))
		case "/api/users":
			_, _ = w.Write([]byte(`[{"name":"rl_test","tags":["administrator"]}]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, User: "rl_test", Password: "rl_test_pass"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "rabbitmq" || meta.Version != "3.13.7" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	// amq.direct should be skipped
	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 structures (1 exchange + 1 queue), got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"schemas": []string{"queues"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 3 {
		t.Fatalf("expected 3 queue fields, got %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 12 || stats[0].Size != 32768 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}

	users, err := c.DiscoverUsers(ctx, nil)
	if err != nil || len(users) != 1 || users[0].Username != "rl_test" {
		t.Fatalf("unexpected users: %+v (err=%v)", users, err)
	}
}

func TestRabbitMQConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
