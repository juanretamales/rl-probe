package export

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"rl-probe/internal/audit"
	"rl-probe/internal/config"
)

func sampleRecords() []audit.Record {
	return []audit.Record{
		{
			Timestamp:  "2026-04-01T10:00:00Z",
			EventID:    "evt-001",
			SourceIP:   "10.0.0.5",
			Endpoint:   "/v1/query",
			Target:     "pg-prod",
			KeyID:      "key-1",
			FinalState: "SUCCESS",
			StatusCode: 200,
			Duration:   "12ms",
		},
		{
			Timestamp:  "2026-04-01T10:01:00Z",
			EventID:    "evt-002",
			SourceIP:   "10.0.0.6",
			Endpoint:   "/v1/targets",
			Target:     "mysql-prod",
			KeyID:      "key-1",
			FinalState: "DENIED",
			StatusCode: 403,
			Duration:   "2ms",
		},
	}
}

func TestSyslogExporter_TCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()

	received := make(chan []string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		var lines []string
		scanner := bufio.NewScanner(conn)
		for scanner.Scan() {
			lines = append(lines, scanner.Text())
		}
		received <- lines
	}()

	exp, err := NewSyslogExporter(ln.Addr().String(), "tcp", 2*time.Second)
	if err != nil {
		t.Fatalf("NewSyslogExporter failed: %v", err)
	}
	if exp.Name() != "syslog" {
		t.Fatalf("expected name syslog, got %s", exp.Name())
	}

	records := sampleRecords()
	if err := exp.Export(context.Background(), "20260401", records); err != nil {
		t.Fatalf("Export failed: %v", err)
	}

	select {
	case lines := <-received:
		if len(lines) != 2 {
			t.Fatalf("expected 2 syslog lines, got %d", len(lines))
		}
		if !strings.HasPrefix(lines[0], "<110>1 2026-04-01T10:00:00Z ") {
			t.Fatalf("unexpected RFC5424 prefix: %s", lines[0])
		}
		if !strings.Contains(lines[0], "evt-001") || !strings.Contains(lines[0], "pg-prod") {
			t.Fatalf("syslog line missing record payload: %s", lines[0])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for syslog lines")
	}
}

func TestSIEMExporter_SuccessAndErrorHygiene(t *testing.T) {
	const secretToken = "super-secret-siem-bearer-token-12345"

	var gotAuth string
	var gotContentType string
	var gotBody string
	var gotMethod string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotAuth = r.Header.Get("Authorization")
		gotContentType = r.Header.Get("Content-Type")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	exp, err := NewSIEMExporter(srv.URL, secretToken, 2*time.Second)
	if err != nil {
		t.Fatalf("NewSIEMExporter failed: %v", err)
	}
	if exp.Name() != "siem" {
		t.Fatalf("expected name siem, got %s", exp.Name())
	}

	records := sampleRecords()
	if err := exp.Export(context.Background(), "20260401", records); err != nil {
		t.Fatalf("Export failed: %v", err)
	}

	if gotMethod != http.MethodPost {
		t.Fatalf("expected POST, got %s", gotMethod)
	}
	if gotAuth != "Bearer "+secretToken {
		t.Fatalf("unexpected Authorization header: %q", gotAuth)
	}
	if gotContentType != "application/x-ndjson" {
		t.Fatalf("unexpected Content-Type: %q", gotContentType)
	}

	lines := strings.Split(strings.TrimSpace(gotBody), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 NDJSON lines, got %d", len(lines))
	}
	var decoded audit.Record
	if err := json.Unmarshal([]byte(lines[0]), &decoded); err != nil {
		t.Fatalf("invalid JSON line: %v", err)
	}
	if decoded.EventID != "evt-001" {
		t.Fatalf("expected evt-001, got %s", decoded.EventID)
	}

	// Verify error hygiene on HTTP 500
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("internal error"))
	}))
	defer errSrv.Close()

	errExp, err := NewSIEMExporter(errSrv.URL, secretToken, 2*time.Second)
	if err != nil {
		t.Fatalf("NewSIEMExporter failed: %v", err)
	}
	exportErr := errExp.Export(context.Background(), "20260401", records)
	if exportErr == nil {
		t.Fatal("expected error on HTTP 500")
	}
	if strings.Contains(exportErr.Error(), secretToken) {
		t.Fatalf("error message leaked secret token: %v", exportErr)
	}
}

func TestS3Exporter_SigV4AndErrorHygiene(t *testing.T) {
	const accessKey = "AKIAEXAMPLEKEY123"
	const secretKey = "s3-super-secret-signing-key-98765"

	var gotMethod string
	var gotPath string
	var gotAuth string
	var gotAmzSHA256 string
	var gotAmzDate string
	var gotBody []byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotAmzSHA256 = r.Header.Get("x-amz-content-sha256")
		gotAmzDate = r.Header.Get("x-amz-date")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := NewS3Exporter(srv.URL, "audit-bucket", "prod/probe-01", "us-east-1", accessKey, secretKey, 2*time.Second)
	if err != nil {
		t.Fatalf("NewS3Exporter failed: %v", err)
	}
	if exp.Name() != "s3" {
		t.Fatalf("expected name s3, got %s", exp.Name())
	}

	records := sampleRecords()
	if err := exp.Export(context.Background(), "20260401", records); err != nil {
		t.Fatalf("Export failed: %v", err)
	}

	if gotMethod != http.MethodPut {
		t.Fatalf("expected PUT, got %s", gotMethod)
	}
	if gotPath != "/audit-bucket/prod/probe-01/audit_20260401.jsonl" {
		t.Fatalf("unexpected S3 path: %q", gotPath)
	}
	if !strings.HasPrefix(gotAuth, "AWS4-HMAC-SHA256 Credential="+accessKey+"/") {
		t.Fatalf("unexpected Authorization header: %q", gotAuth)
	}
	if !strings.Contains(gotAuth, "SignedHeaders=host;x-amz-content-sha256;x-amz-date") {
		t.Fatalf("missing SignedHeaders in Authorization: %q", gotAuth)
	}
	if gotAmzDate == "" {
		t.Fatal("missing x-amz-date header")
	}

	expectedSum := sha256.Sum256(gotBody)
	expectedHex := hex.EncodeToString(expectedSum[:])
	if gotAmzSHA256 != expectedHex {
		t.Fatalf("x-amz-content-sha256 mismatch: got %q, want %q", gotAmzSHA256, expectedHex)
	}

	lines := strings.Split(strings.TrimSpace(string(gotBody)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 JSONL lines, got %d", len(lines))
	}

	// Verify error hygiene on HTTP 403
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer errSrv.Close()

	errExp, err := NewS3Exporter(errSrv.URL, "audit-bucket", "", "us-east-1", accessKey, secretKey, 2*time.Second)
	if err != nil {
		t.Fatalf("NewS3Exporter failed: %v", err)
	}
	exportErr := errExp.Export(context.Background(), "20260401", records)
	if exportErr == nil {
		t.Fatal("expected error on HTTP 403")
	}
	if strings.Contains(exportErr.Error(), secretKey) || strings.Contains(exportErr.Error(), accessKey) {
		t.Fatalf("error message leaked S3 credentials: %v", exportErr)
	}
}

func TestFactoryAndLoadDailyRecords(t *testing.T) {
	tmpDir := t.TempDir()
	logPath := filepath.Join(tmpDir, "audit_20260401.log")

	f, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("failed to create test audit log: %v", err)
	}
	w := csv.NewWriter(f)
	w.Comma = ';'
	if err := w.Write([]string{
		"evt-1",
		"2026-04-01T12:00:00Z",
		"10.0.0.1",
		"/v1/query",
		`{"target":"pg-1","final_state":"SUCCESS","status_code":200,"duration":"5ms"}`,
		"key-1",
		"",
		"sig1",
	}); err != nil {
		t.Fatalf("failed to write csv row: %v", err)
	}
	w.Flush()
	if err := w.Error(); err != nil {
		t.Fatalf("csv flush failed: %v", err)
	}
	f.Close()

	records, err := LoadDailyRecords(tmpDir, "20260401")
	if err != nil {
		t.Fatalf("LoadDailyRecords failed: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
	if records[0].EventID != "evt-1" || records[0].Target != "pg-1" || records[0].StatusCode != 200 {
		t.Fatalf("unexpected decoded record: %+v", records[0])
	}

	t.Setenv("TEST_SIEM_TOKEN", "tok-123")
	exp, err := NewExporter(config.AuditExportConfig{
		Enabled:     true,
		Destination: "siem",
		Endpoint:    "https://siem.example.com/ingest",
		TokenEnv:    "TEST_SIEM_TOKEN",
	})
	if err != nil {
		t.Fatalf("NewExporter failed: %v", err)
	}
	if exp.Name() != "siem" {
		t.Fatalf("expected siem exporter, got %s", exp.Name())
	}
}
