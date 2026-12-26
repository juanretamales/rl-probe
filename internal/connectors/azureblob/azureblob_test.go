package azureblob

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"rl-probe/internal/domain"
)

func TestAzureBlobConnector_DiscoveryAndSharedKey(t *testing.T) {
	testKey := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "SharedKey devstoreaccount1:") {
			t.Errorf("expected SharedKey Authorization header, got %q", auth)
		}
		w.Header().Set("Content-Type", "application/xml")
		switch {
		case r.URL.Path == "/devstoreaccount1" && r.URL.Query().Get("comp") == "list":
			_, _ = w.Write([]byte(`
<EnumerationResults>
  <Containers>
    <Container><Name>raw-zone</Name></Container>
    <Container><Name>curated-zone</Name></Container>
  </Containers>
</EnumerationResults>`))
		case r.URL.Path == "/devstoreaccount1/raw-zone" && r.URL.Query().Get("comp") == "list":
			_, _ = w.Write([]byte(`
<EnumerationResults>
  <Blobs>
    <Blob><Name>sales/2026/orders.parquet</Name><Properties><Content-Length>4096</Content-Length></Properties></Blob>
    <Blob><Name>sales/2026/items.parquet</Name><Properties><Content-Length>2048</Content-Length></Properties></Blob>
    <Blob><Name>logs/app.json</Name><Properties><Content-Length>512</Content-Length></Properties></Blob>
  </Blobs>
</EnumerationResults>`))
		case r.URL.Path == "/devstoreaccount1/curated-zone":
			_, _ = w.Write([]byte(`<EnumerationResults><Blobs></Blobs></EnumerationResults>`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewConnector(Config{
		BaseURL:     srv.URL + "/devstoreaccount1",
		AccountName: "devstoreaccount1",
		AccountKey:  testKey,
	})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "azure_blob" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	scope := map[string]any{"databases": []string{"raw-zone"}}
	structs, err := c.DiscoverStructures(ctx, scope)
	if err != nil || len(structs) != 2 || structs[0].Name != "logs" || structs[1].Name != "sales" {
		t.Fatalf("unexpected structures: %+v (err=%v)", structs, err)
	}

	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 10 {
		t.Fatalf("expected 10 fields (5 per prefix), got %d (err=%v)", len(fields), err)
	}

	stats, err := c.DiscoverStatistics(ctx, scope)
	if err != nil || len(stats) != 2 || stats[1].Table != "sales" || stats[1].RowCount != 2 || stats[1].Size != 6144 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestAzureBlobConnector_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	c := NewConnector(Config{BaseURL: srv.URL + "/devstoreaccount1"})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
