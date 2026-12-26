package observability_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"rl-probe/internal/config"
	"rl-probe/internal/observability"
)

type mockTargetPinger struct {
	mu      sync.Mutex
	err     error
	calls   int
	pingedC chan struct{}
}

func newMockTargetPinger(err error) *mockTargetPinger {
	return &mockTargetPinger{
		err:     err,
		pingedC: make(chan struct{}, 16),
	}
}

func (m *mockTargetPinger) Ping(ctx context.Context) error {
	m.mu.Lock()
	m.calls++
	err := m.err
	m.mu.Unlock()

	select {
	case m.pingedC <- struct{}{}:
	default:
	}
	return err
}

func (m *mockTargetPinger) CallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

func waitForPing(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for poller ping")
	}
}

func TestPoller_StartRecordsUpMetric(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	poller := observability.NewPoller(storage)

	pinger := newMockTargetPinger(nil)
	poller.RegisterTarget("pg-up", pinger, config.MonitoringConfig{
		Enabled:       true,
		Interval:      "10s",
		RetentionDays: 7,
	})

	poller.Start()
	waitForPing(t, pinger.pingedC)
	poller.Stop()

	today := time.Now().UTC().Format("20060102")
	records, err := storage.Read("pg-up", today)
	if err != nil {
		t.Fatalf("failed to read metrics: %v", err)
	}
	if len(records) == 0 {
		t.Fatal("expected at least 1 metric record persisted after initial ping")
	}

	rec := records[0]
	if rec.TargetID != "pg-up" {
		t.Errorf("expected target_id pg-up, got %q", rec.TargetID)
	}
	if !rec.IsUp {
		t.Errorf("expected IsUp=true, got false (error=%q)", rec.Error)
	}
	if rec.Error != "" {
		t.Errorf("expected empty error on healthy ping, got %q", rec.Error)
	}
	if rec.LatencyMs < 0 {
		t.Errorf("expected non-negative latency, got %f", rec.LatencyMs)
	}
	if _, err := time.Parse(time.RFC3339, rec.Timestamp); err != nil {
		t.Errorf("expected valid RFC3339 timestamp, got %q: %v", rec.Timestamp, err)
	}
}

func TestPoller_StartRecordsDownMetricOnError(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	poller := observability.NewPoller(storage)

	pinger := newMockTargetPinger(errors.New("connection refused"))
	poller.RegisterTarget("pg-down", pinger, config.MonitoringConfig{
		Enabled:       true,
		Interval:      "10s",
		RetentionDays: 7,
	})

	poller.Start()
	waitForPing(t, pinger.pingedC)
	poller.Stop()

	today := time.Now().UTC().Format("20060102")
	records, err := storage.Read("pg-down", today)
	if err != nil {
		t.Fatalf("failed to read metrics: %v", err)
	}
	if len(records) == 0 {
		t.Fatal("expected at least 1 metric record persisted on failed ping")
	}

	rec := records[0]
	if rec.IsUp {
		t.Errorf("expected IsUp=false when ping fails")
	}
	if rec.Error != "connection refused" {
		t.Errorf("expected error %q, got %q", "connection refused", rec.Error)
	}
}

func TestPoller_DisabledTargetNotPolled(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	poller := observability.NewPoller(storage)

	pinger := newMockTargetPinger(nil)
	poller.RegisterTarget("pg-disabled", pinger, config.MonitoringConfig{
		Enabled:  false,
		Interval: "1s",
	})

	poller.Start()
	poller.Stop()

	if pinger.CallCount() != 0 {
		t.Errorf("expected 0 pings for disabled target, got %d", pinger.CallCount())
	}
}

func TestPoller_UpdateConfigLifecycle(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	poller := observability.NewPoller(storage)
	defer poller.Stop()

	// Updating unregistered target must return error
	if err := poller.UpdateConfig("unknown", true, "5s"); err == nil {
		t.Fatal("expected error updating unregistered target")
	}

	pinger := newMockTargetPinger(nil)
	poller.RegisterTarget("pg-dynamic", pinger, config.MonitoringConfig{
		Enabled:  false,
		Interval: "30s",
	})

	// Enable via UpdateConfig -> triggers initial ping
	if err := poller.UpdateConfig("pg-dynamic", true, "10s"); err != nil {
		t.Fatalf("UpdateConfig enable failed: %v", err)
	}
	waitForPing(t, pinger.pingedC)

	// Reconfigure with invalid/short interval -> falls back to default 30s and triggers fresh loop ping
	if err := poller.UpdateConfig("pg-dynamic", true, "not-a-duration"); err != nil {
		t.Fatalf("UpdateConfig with fallback interval failed: %v", err)
	}
	waitForPing(t, pinger.pingedC)

	// Disable via UpdateConfig -> stops active loop cleanly
	if err := poller.UpdateConfig("pg-dynamic", false, ""); err != nil {
		t.Fatalf("UpdateConfig disable failed: %v", err)
	}

	poller.Stop()

	today := time.Now().UTC().Format("20060102")
	records, err := storage.Read("pg-dynamic", today)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if len(records) < 2 {
		t.Errorf("expected at least 2 recorded pings across enable + restart, got %d", len(records))
	}
}

func TestPoller_InitialCleanupRemovesExpiredFiles(t *testing.T) {
	baseDir := t.TempDir()
	storage := observability.NewStorage(baseDir)

	targetDir := filepath.Join(baseDir, "pg-cleanup")
	if err := os.MkdirAll(targetDir, 0755); err != nil {
		t.Fatalf("failed to create target dir: %v", err)
	}
	oldFile := filepath.Join(targetDir, "20200101.jsonl")
	if err := os.WriteFile(oldFile, []byte("{}\n"), 0644); err != nil {
		t.Fatalf("failed to create old metrics file: %v", err)
	}

	poller := observability.NewPoller(storage)
	pinger := newMockTargetPinger(nil)
	poller.RegisterTarget("pg-cleanup", pinger, config.MonitoringConfig{
		Enabled:       true,
		Interval:      "30s",
		RetentionDays: 7,
	})

	poller.Start()
	waitForPing(t, pinger.pingedC)
	poller.Stop()

	if _, err := os.Stat(oldFile); !os.IsNotExist(err) {
		t.Errorf("expected expired metrics file %s to be deleted during initial cleanup", oldFile)
	}
}
