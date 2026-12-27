package bigtable

import (
	"context"
	"net"
	"testing"

	btpb "cloud.google.com/go/bigtable/admin/apiv2/adminpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

type fakeBTAdminServer struct {
	btpb.UnimplementedBigtableTableAdminServer
}

func (s *fakeBTAdminServer) ListTables(ctx context.Context, req *btpb.ListTablesRequest) (*btpb.ListTablesResponse, error) {
	return &btpb.ListTablesResponse{
		Tables: []*btpb.Table{
			{Name: req.Parent + "/tables/events"},
		},
	}, nil
}

func (s *fakeBTAdminServer) GetTable(ctx context.Context, req *btpb.GetTableRequest) (*btpb.Table, error) {
	return &btpb.Table{
		Name: req.Name,
		ColumnFamilies: map[string]*btpb.ColumnFamily{
			"meta":    {},
			"payload": {},
		},
	}, nil
}

func (s *fakeBTAdminServer) DeleteTable(ctx context.Context, req *btpb.DeleteTableRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func TestBigtableConnector(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	btpb.RegisterBigtableTableAdminServer(srv, &fakeBTAdminServer{})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	addr := lis.Addr().(*net.TCPAddr)
	conn := NewConnector(Config{
		TargetID:   "bt-test",
		Host:       "127.0.0.1",
		Port:       addr.Port,
		ProjectID:  "demo-proj",
		InstanceID: "demo-inst",
	})
	defer func() { _ = conn.Close() }()

	ctx := context.Background()
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := conn.DiscoverMetadata(ctx)
	if err != nil {
		t.Fatalf("DiscoverMetadata failed: %v", err)
	}
	if meta.Name != "bigtable" || meta.Version != "v2" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	structs, err := conn.DiscoverStructures(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStructures failed: %v", err)
	}
	if len(structs) != 1 || structs[0].Name != "events" {
		t.Fatalf("unexpected structures: %+v", structs)
	}
	fields, err := conn.DiscoverFields(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverFields failed: %v", err)
	}
	if len(fields) != 3 {
		t.Fatalf("expected 3 fields (row_key + 2 column families), got %d", len(fields))
	}
	stats, err := conn.DiscoverStatistics(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverStatistics failed: %v", err)
	}
	if len(stats) != 1 {
		t.Fatalf("expected 1 stat, got %d", len(stats))
	}
	users, err := conn.DiscoverUsers(ctx, nil)
	if err != nil {
		t.Fatalf("DiscoverUsers failed: %v", err)
	}
	if len(users) != 0 {
		t.Fatalf("expected 0 users, got %d", len(users))
	}
}
