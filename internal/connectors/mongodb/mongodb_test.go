package mongodb_test

import (
	"context"
	"errors"
	"testing"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/mongodb"
	"rl-probe/internal/domain"
)

type mockMongoDriver struct {
	pingErr          error
	buildInfoVersion string
	buildInfoErr     error
	collections      []string
	collectionsErr   error
	fields           []connectors.Field
	fieldsErr        error
	docCount         int64
	sizeBytes        int64
	statsErr         error
	users            []connectors.User
	usersErr         error
	closed           bool
}

func (m *mockMongoDriver) Ping(ctx context.Context) error {
	return m.pingErr
}

func (m *mockMongoDriver) GetBuildInfo(ctx context.Context) (string, error) {
	return m.buildInfoVersion, m.buildInfoErr
}

func (m *mockMongoDriver) ListCollections(ctx context.Context) ([]string, error) {
	return m.collections, m.collectionsErr
}

func (m *mockMongoDriver) SampleFields(ctx context.Context, collName string) ([]connectors.Field, error) {
	return m.fields, m.fieldsErr
}

func (m *mockMongoDriver) GetCollectionStats(ctx context.Context, collName string) (int64, int64, error) {
	return m.docCount, m.sizeBytes, m.statsErr
}

func (m *mockMongoDriver) ListUsers(ctx context.Context) ([]connectors.User, error) {
	return m.users, m.usersErr
}

func (m *mockMongoDriver) Close(ctx context.Context) error {
	m.closed = true
	return nil
}

func TestMongoDB_Ping(t *testing.T) {
	mock := &mockMongoDriver{}
	c := mongodb.NewConnector(mock, "sample_mflix")

	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("expected no error on ping, got %v", err)
	}
}

func TestMongoDB_PingError(t *testing.T) {
	mock := &mockMongoDriver{pingErr: errors.New("server selection error")}
	c := mongodb.NewConnector(mock, "sample_mflix")

	err := c.Ping(context.Background())
	if err == nil {
		t.Fatal("expected error on ping, got nil")
	}

	probeErr, ok := err.(*domain.ProbeError)
	if !ok || probeErr.Code != domain.ErrConnectivityError {
		t.Errorf("expected ErrConnectivityError, got %v", err)
	}
}

func TestMongoDB_DiscoverMetadata(t *testing.T) {
	mock := &mockMongoDriver{buildInfoVersion: "8.0.4"}
	c := mongodb.NewConnector(mock, "sample_mflix")

	meta, err := c.DiscoverMetadata(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if meta.Name != "mongodb" || meta.Version != "8.0.4" {
		t.Errorf("unexpected metadata: %+v", meta)
	}
}

func TestMongoDB_DiscoverStructures(t *testing.T) {
	mock := &mockMongoDriver{
		collections: []string{"movies", "comments", "users"},
	}
	c := mongodb.NewConnector(mock, "sample_mflix")

	scope := map[string]any{
		"schemas": []string{"movies", "users"},
	}

	structures, err := c.DiscoverStructures(context.Background(), scope)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(structures) != 2 {
		t.Fatalf("expected 2 structures after scope filtering, got %d", len(structures))
	}
	if structures[0].Name != "movies" || structures[0].Type != "collection" {
		t.Errorf("unexpected structure: %+v", structures[0])
	}
}

func TestMongoDB_DiscoverFields(t *testing.T) {
	mock := &mockMongoDriver{
		collections: []string{"movies"},
		fields: []connectors.Field{
			{Database: "sample_mflix", Schema: "sample_mflix", Table: "movies", Name: "_id", Type: "objectId", IsPK: true},
			{Database: "sample_mflix", Schema: "sample_mflix", Table: "movies", Name: "title", Type: "string"},
		},
	}
	c := mongodb.NewConnector(mock, "sample_mflix")

	fields, err := c.DiscoverFields(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(fields) != 2 {
		t.Fatalf("expected 2 fields, got %d", len(fields))
	}
	if !fields[0].IsPK || fields[0].Name != "_id" {
		t.Errorf("unexpected field: %+v", fields[0])
	}
}

func TestMongoDB_DiscoverStatistics(t *testing.T) {
	mock := &mockMongoDriver{
		collections: []string{"movies"},
		docCount:    23530,
		sizeBytes:   40960000,
	}
	c := mongodb.NewConnector(mock, "sample_mflix")

	stats, err := c.DiscoverStatistics(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(stats) != 1 || stats[0].RowCount != 23530 || stats[0].Size != 40960000 {
		t.Errorf("unexpected stats: %+v", stats)
	}
}

func TestMongoDB_DiscoverUsers(t *testing.T) {
	mock := &mockMongoDriver{
		users: []connectors.User{
			{Username: "rl_catalog", Permissions: []string{"readAnyDatabase", "clusterMonitor"}},
		},
	}
	c := mongodb.NewConnector(mock, "sample_mflix")

	users, err := c.DiscoverUsers(context.Background(), nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(users) != 1 || users[0].Username != "rl_catalog" {
		t.Errorf("unexpected users: %+v", users)
	}
}

func TestMongoDB_Close(t *testing.T) {
	mock := &mockMongoDriver{}
	c := mongodb.NewConnector(mock, "sample_mflix")

	if err := c.Close(); err != nil {
		t.Fatalf("expected no error on close, got %v", err)
	}
	if !mock.closed {
		t.Fatal("expected driver to be closed")
	}
}
