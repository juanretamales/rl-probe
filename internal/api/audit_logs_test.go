package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"rl-probe/internal/api"
	"rl-probe/internal/audit"
	"rl-probe/internal/config"
	"rl-probe/internal/domain"
)

func TestAuditLogsHandler_HappyPathWithAuditLogger(t *testing.T) {
	logDir := t.TempDir()
	dateStr := "20260725"
	logFilePath := filepath.Join(logDir, "audit_"+dateStr+".log")

	f, err := os.Create(logFilePath)
	if err != nil {
		t.Fatalf("failed to create temp audit log file: %v", err)
	}

	logger := audit.NewLogger(f, nil, "", "metadata", "fail_open")
	_ = logger.Write(audit.Record{
		EventID:    "evt-001",
		Timestamp:  "2026-07-25T12:00:00Z",
		SourceIP:   "10.20.30.15",
		Endpoint:   "/v1/query",
		Target:     "pg-prod",
		KeyID:      "key-01",
		StatusCode: 200,
	})
	_ = logger.Write(audit.Record{
		EventID:    "evt-002",
		Timestamp:  "2026-07-25T12:01:00Z",
		SourceIP:   "10.20.30.15",
		Endpoint:   "/v1/users",
		Target:     "pg-prod",
		KeyID:      "key-01",
		StatusCode: 200,
	})
	_ = logger.Write(audit.Record{
		EventID:    "evt-003",
		Timestamp:  "2026-07-25T12:02:00Z",
		SourceIP:   "10.20.30.16",
		Endpoint:   "/v1/query",
		Target:     "ora-core",
		KeyID:      "key-02",
		StatusCode: 200,
	})
	logger.Close()
	_ = f.Close()

	cfg := &config.Config{
		Audit: config.AuditConfig{LogDir: logDir},
	}

	handler := api.AuditLogsHandler(cfg)
	req := httptest.NewRequest(http.MethodGet, "/v1/logs?date="+dateStr, nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rr.Code, rr.Body.String())
	}

	var resp domain.AuditLogResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode AuditLogResponse: %v", err)
	}

	if resp.Date != dateStr {
		t.Errorf("expected date %q, got %q", dateStr, resp.Date)
	}
	if resp.Metrics.TotalEvents != 3 {
		t.Errorf("expected total_events=3, got %d", resp.Metrics.TotalEvents)
	}
	if resp.Metrics.EventsBySourceIP["10.20.30.15"] != 2 || resp.Metrics.EventsBySourceIP["10.20.30.16"] != 1 {
		t.Errorf("unexpected events_by_source_ip: %v", resp.Metrics.EventsBySourceIP)
	}
	if resp.Metrics.EventsByEndpoint["/v1/query"] != 2 || resp.Metrics.EventsByEndpoint["/v1/users"] != 1 {
		t.Errorf("unexpected events_by_endpoint: %v", resp.Metrics.EventsByEndpoint)
	}
	if len(resp.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(resp.Records))
	}
	if resp.Records[0].EventID != "evt-001" || resp.Records[0].KeyID != "key-01" || resp.Records[0].Signature == "" {
		t.Errorf("unexpected first record: %+v", resp.Records[0])
	}
	if resp.Records[0].Parameters["target"] != "pg-prod" {
		t.Errorf("expected parsed parameters target=pg-prod, got %v", resp.Records[0].Parameters)
	}
}

func TestAuditLogsHandler_MissingFileReturnsEmptyResponse(t *testing.T) {
	cfg := &config.Config{
		Audit: config.AuditConfig{LogDir: t.TempDir()},
	}
	handler := api.AuditLogsHandler(cfg)

	req := httptest.NewRequest(http.MethodGet, "/v1/logs?date=20991231", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for missing log date, got %d", rr.Code)
	}

	var resp domain.AuditLogResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode AuditLogResponse: %v", err)
	}

	if resp.Date != "20991231" {
		t.Errorf("expected date 20991231, got %q", resp.Date)
	}
	if resp.Metrics.TotalEvents != 0 {
		t.Errorf("expected 0 total events, got %d", resp.Metrics.TotalEvents)
	}
	if resp.Records == nil || len(resp.Records) != 0 {
		t.Errorf("expected empty non-nil records slice, got %#v", resp.Records)
	}
}

func TestAuditLogsHandler_DefaultTodayDate(t *testing.T) {
	logDir := t.TempDir()
	today := time.Now().UTC().Format("20060102")
	line := "evt-today;2026-07-25T00:00:00Z;127.0.0.1;/v1/targets;\"{\"\"status_code\"\":200}\";k1;;sig123\n"
	if err := os.WriteFile(filepath.Join(logDir, "audit_"+today+".log"), []byte(line), 0644); err != nil {
		t.Fatalf("failed to write today's audit log: %v", err)
	}

	cfg := &config.Config{Audit: config.AuditConfig{LogDir: logDir}}
	handler := api.AuditLogsHandler(cfg)

	req := httptest.NewRequest(http.MethodGet, "/v1/logs", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rr.Code)
	}

	var resp domain.AuditLogResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode AuditLogResponse: %v", err)
	}
	if resp.Date != today {
		t.Errorf("expected default today date %q, got %q", today, resp.Date)
	}
	if len(resp.Records) != 1 || resp.Records[0].EventID != "evt-today" {
		t.Errorf("unexpected records for today: %+v", resp.Records)
	}
}

func TestAuditLogsHandler_SkipsMalformedRows(t *testing.T) {
	logDir := t.TempDir()
	content := "" +
		"evt-1;2026-07-25T00:00:00Z;10.0.0.1;/v1/query;\"{\"\"target\"\":\"\"t1\"\"}\";k1;;sig1\n" +
		"malformed-short-row;only-two-cols\n" +
		"evt-2;2026-07-25T00:01:00Z;10.0.0.2;/v1/users;\"{\"\"target\"\":\"\"t2\"\"}\";k2;;sig2\n"

	if err := os.WriteFile(filepath.Join(logDir, "audit_20260725.log"), []byte(content), 0644); err != nil {
		t.Fatalf("failed to write test CSV: %v", err)
	}

	cfg := &config.Config{Audit: config.AuditConfig{LogDir: logDir}}
	handler := api.AuditLogsHandler(cfg)

	req := httptest.NewRequest(http.MethodGet, "/v1/logs?date=20260725", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rr.Code)
	}

	var resp domain.AuditLogResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode AuditLogResponse: %v", err)
	}
	if len(resp.Records) != 2 {
		t.Fatalf("expected 2 valid records after skipping malformed row, got %d", len(resp.Records))
	}
	if resp.Metrics.TotalEvents != 2 {
		t.Errorf("expected total_events=2 matching valid records, got %d", resp.Metrics.TotalEvents)
	}
}

func TestAuditLogsHandler_InvalidCSVReturns500(t *testing.T) {
	logDir := t.TempDir()
	// Unterminated quote causes encoding/csv ReadAll to fail
	if err := os.WriteFile(filepath.Join(logDir, "audit_20260725.log"), []byte("\"unterminated;quote"), 0644); err != nil {
		t.Fatalf("failed to write bad CSV: %v", err)
	}

	cfg := &config.Config{Audit: config.AuditConfig{LogDir: logDir}}
	handler := api.AuditLogsHandler(cfg)

	req := httptest.NewRequest(http.MethodGet, "/v1/logs?date=20260725", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 Internal Server Error for corrupt CSV, got %d", rr.Code)
	}
}

func TestAuditLogsHandler_MethodNotAllowed(t *testing.T) {
	cfg := &config.Config{Audit: config.AuditConfig{LogDir: t.TempDir()}}
	handler := api.AuditLogsHandler(cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/logs", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 Method Not Allowed, got %d", rr.Code)
	}
}

func TestAuditLogsHandler_RejectsInvalidDateAndPathTraversal(t *testing.T) {
	cfg := &config.Config{
		Probe: config.ProbeConfig{ID: "probe-audit-sec"},
		Audit: config.AuditConfig{LogDir: t.TempDir()},
	}
	handler := api.AuditLogsHandler(cfg)

	badDates := []string{
		"../../etc/passwd",
		"..\\..\\secret",
		"../audit_20260725",
		"2026-07-25",
		"2026072",
		"202607250",
		"20261301",
		"20260230",
		"abcdefgh",
		"20260725/extra",
	}

	for _, bad := range badDates {
		t.Run(bad, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/logs?date="+bad, nil)
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Errorf("expected 400 Bad Request for date=%q, got %d (body: %s)", bad, rr.Code, rr.Body.String())
			}
		})
	}
}
