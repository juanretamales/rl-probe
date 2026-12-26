package dynamodb

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/domain"
)

func TestDynamoDBConnector_DiscoveryAndSigV4(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=ak/") {
			t.Errorf("expected SigV4 header, got %q", auth)
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Header.Get("X-Amz-Target") {
		case "DynamoDB_20120810.ListTables":
			_, _ = w.Write([]byte(`{"TableNames":["rl_orders","rl_sessions"]}`))
		case "DynamoDB_20120810.DescribeTable":
			_, _ = w.Write([]byte(`{
				"Table": {
					"TableName": "rl_orders",
					"ItemCount": 520,
					"TableSizeBytes": 65536,
					"AttributeDefinitions": [
						{"AttributeName": "order_id", "AttributeType": "S"},
						{"AttributeName": "created_at", "AttributeType": "N"}
					],
					"KeySchema": [
						{"AttributeName": "order_id", "KeyType": "HASH"},
						{"AttributeName": "created_at", "KeyType": "RANGE"}
					]
				}
			}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, Region: "us-east-1", AccessKey: "ak", SecretKey: "sk"})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "dynamodb" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 tables, got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"tables": []string{"rl_orders"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 2 || !fields[0].IsPK || fields[0].Type != "string" || fields[1].Type != "number" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 1 || stats[0].RowCount != 520 || stats[0].Size != 65536 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestDynamoDBConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
