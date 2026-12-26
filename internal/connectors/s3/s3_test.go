package s3

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/domain"
)

func TestS3Connector_DiscoveryAndSigV4(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=minioadmin/") {
			t.Errorf("expected SigV4 Authorization header, got %q", auth)
		}
		w.Header().Set("Content-Type", "application/xml")
		switch r.URL.Path {
		case "/":
			_, _ = w.Write([]byte(`
<ListAllMyBucketsResult>
  <Buckets>
    <Bucket><Name>raw-lake</Name></Bucket>
    <Bucket><Name>ml-artifacts</Name></Bucket>
  </Buckets>
</ListAllMyBucketsResult>`))
		case "/raw-lake":
			_, _ = w.Write([]byte(`
<ListBucketResult>
  <Contents><Key>orders/2026/orders.csv</Key><Size>1024</Size><StorageClass>STANDARD</StorageClass></Contents>
  <Contents><Key>orders/2026/items.parquet</Key><Size>2048</Size><StorageClass>STANDARD</StorageClass></Contents>
  <Contents><Key>events/signup.json</Key><Size>512</Size><StorageClass>STANDARD</StorageClass></Contents>
</ListBucketResult>`))
		case "/ml-artifacts":
			_, _ = w.Write([]byte(`<ListBucketResult></ListBucketResult>`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{
		BaseURL:   srv.URL,
		Region:    "us-east-1",
		AccessKey: "minioadmin",
		SecretKey: "minioadmin123",
	})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "s3" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	scope := map[string]any{"databases": []string{"raw-lake"}}
	structs, err := c.DiscoverStructures(ctx, scope)
	if err != nil || len(structs) != 2 {
		t.Fatalf("expected 2 prefixes in raw-lake, got %+v (err=%v)", structs, err)
	}
	if structs[0].Name != "events" || structs[1].Name != "orders" {
		t.Fatalf("unexpected prefix order/names: %+v", structs)
	}

	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 10 {
		t.Fatalf("expected 10 fields (5 per prefix), got %d (err=%v)", len(fields), err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 2 {
		t.Fatalf("expected 2 stats, got %+v (err=%v)", stats, err)
	}
	if stats[1].Table != "orders" || stats[1].RowCount != 2 || stats[1].Size != 3072 {
		t.Fatalf("unexpected orders stats: %+v", stats[1])
	}
}

func TestS3Connector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL, AccessKey: "bad", SecretKey: "bad"})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
