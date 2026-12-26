package observability_test

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"rl-probe/internal/observability"
)

func TestStorage_WriteAndReadRoundTrip(t *testing.T) {
	baseDir := t.TempDir()
	storage := observability.NewStorage(baseDir)

	recs := []observability.MetricRecord{
		{
			Timestamp: "2026-07-25T08:00:00Z",
			TargetID:  "pg-prod",
			IsUp:      true,
			LatencyMs: 3.45,
		},
		{
			Timestamp: "2026-07-25T08:00:30Z",
			TargetID:  "pg-prod",
			IsUp:      false,
			LatencyMs: 5000.12,
			Error:     "dial tcp: i/o timeout",
		},
	}

	for _, r := range recs {
		if err := storage.Write(r); err != nil {
			t.Fatalf("Write failed: %v", err)
		}
	}

	expectedPath := filepath.Join(baseDir, "pg-prod", "20260725.jsonl")
	if _, err := os.Stat(expectedPath); err != nil {
		t.Fatalf("expected metrics file at %s, got stat error: %v", expectedPath, err)
	}

	got, err := storage.Read("pg-prod", "20260725")
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 records, got %d", len(got))
	}
	if got[0] != recs[0] {
		t.Errorf("record[0] mismatch: got %+v, want %+v", got[0], recs[0])
	}
	if got[1] != recs[1] {
		t.Errorf("record[1] mismatch: got %+v, want %+v", got[1], recs[1])
	}
}

func TestStorage_WriteFallbackTimestampUsesTodayUTC(t *testing.T) {
	baseDir := t.TempDir()
	storage := observability.NewStorage(baseDir)

	today := time.Now().UTC().Format("20060102")
	rec := observability.MetricRecord{
		Timestamp: "not-a-valid-rfc3339",
		TargetID:  "ora-01",
		IsUp:      true,
		LatencyMs: 1.5,
	}

	if err := storage.Write(rec); err != nil {
		t.Fatalf("Write with fallback timestamp failed: %v", err)
	}

	got, err := storage.Read("ora-01", today)
	if err != nil {
		t.Fatalf("Read today failed: %v", err)
	}
	if len(got) != 1 || got[0].TargetID != "ora-01" {
		t.Errorf("expected 1 record under today's date %s, got %+v", today, got)
	}
}

func TestStorage_ReadMissingFileReturnsEmptySlice(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())

	got, err := storage.Read("nonexistent-target", "20260725")
	if err != nil {
		t.Fatalf("expected nil error for missing file, got %v", err)
	}
	if got == nil || len(got) != 0 {
		t.Errorf("expected empty non-nil slice, got %#v", got)
	}
}

func TestStorage_ReadSkipsBlankAndCorruptLines(t *testing.T) {
	baseDir := t.TempDir()
	targetDir := filepath.Join(baseDir, "pg-corrupt")
	if err := os.MkdirAll(targetDir, 0755); err != nil {
		t.Fatalf("failed to mkdir: %v", err)
	}

	content := "" +
		`{"timestamp":"2026-07-25T10:00:00Z","target_id":"pg-corrupt","is_up":true,"latency_ms":2.5}` + "\n" +
		"\n" +
		"   \n" +
		"{corrupt json line\n" +
		`{"timestamp":"2026-07-25T10:01:00Z","target_id":"pg-corrupt","is_up":false,"latency_ms":100,"error":"down"}` + "\n"

	if err := os.WriteFile(filepath.Join(targetDir, "20260725.jsonl"), []byte(content), 0644); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}

	storage := observability.NewStorage(baseDir)
	got, err := storage.Read("pg-corrupt", "20260725")
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 valid records, got %d (%+v)", len(got), got)
	}
	if !got[0].IsUp || got[1].IsUp || got[1].Error != "down" {
		t.Errorf("unexpected parsed records: %+v", got)
	}
}

func TestStorage_CleanupRemovesOnlyExpiredJSONLFiles(t *testing.T) {
	baseDir := t.TempDir()
	targetID := "pg-retention"
	targetDir := filepath.Join(baseDir, targetID)
	if err := os.MkdirAll(targetDir, 0755); err != nil {
		t.Fatalf("failed to create target dir: %v", err)
	}

	now := time.Now().UTC()
	oldDate := now.AddDate(0, 0, -10).Format("20060102")
	boundaryDate := now.AddDate(0, 0, -7).Format("20060102")
	recentDate := now.AddDate(0, 0, -2).Format("20060102")
	todayDate := now.Format("20060102")

	filesToCreate := []string{
		oldDate + ".jsonl",
		boundaryDate + ".jsonl",
		recentDate + ".jsonl",
		todayDate + ".jsonl",
		"20000101.txt", // non-jsonl file must NOT be removed
	}
	for _, name := range filesToCreate {
		if err := os.WriteFile(filepath.Join(targetDir, name), []byte("{}\n"), 0644); err != nil {
			t.Fatalf("failed to create %s: %v", name, err)
		}
	}
	// Subdirectory must NOT be removed
	subDir := filepath.Join(targetDir, "20000101.jsonl_dir")
	if err := os.MkdirAll(subDir, 0755); err != nil {
		t.Fatalf("failed to create subdir: %v", err)
	}

	storage := observability.NewStorage(baseDir)
	if err := storage.Cleanup(targetID, 7); err != nil {
		t.Fatalf("Cleanup failed: %v", err)
	}

	// Old file should be deleted
	if _, err := os.Stat(filepath.Join(targetDir, oldDate+".jsonl")); !os.IsNotExist(err) {
		t.Errorf("expected expired file %s.jsonl to be removed", oldDate)
	}

	// Boundary, recent, today, non-jsonl, and subdir must still exist
	mustExist := []string{
		filepath.Join(targetDir, boundaryDate+".jsonl"),
		filepath.Join(targetDir, recentDate+".jsonl"),
		filepath.Join(targetDir, todayDate+".jsonl"),
		filepath.Join(targetDir, "20000101.txt"),
		subDir,
	}
	for _, p := range mustExist {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("expected %s to remain after cleanup, got error: %v", p, err)
		}
	}
}

func TestStorage_CleanupMissingDirReturnsNil(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	if err := storage.Cleanup("missing-target", 7); err != nil {
		t.Fatalf("expected nil error for missing target dir, got %v", err)
	}
}

func TestStorage_ConcurrentWrites(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())

	const workers = 10
	const writesPerWorker = 5
	var wg sync.WaitGroup
	wg.Add(workers)

	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < writesPerWorker; i++ {
				err := storage.Write(observability.MetricRecord{
					Timestamp: "2026-07-25T12:00:00Z",
					TargetID:  "concurrent-target",
					IsUp:      true,
					LatencyMs: float64(workerID*10 + i),
				})
				if err != nil {
					t.Errorf("concurrent write failed: %v", err)
				}
			}
		}(w)
	}
	wg.Wait()

	got, err := storage.Read("concurrent-target", "20260725")
	if err != nil {
		t.Fatalf("Read after concurrent writes failed: %v", err)
	}
	if len(got) != workers*writesPerWorker {
		t.Fatalf("expected %d records, got %d", workers*writesPerWorker, len(got))
	}

	// Ensure every record has valid TargetID
	for i, rec := range got {
		if rec.TargetID != "concurrent-target" {
			t.Errorf("record[%d] corrupted: %s", i, fmt.Sprintf("%+v", rec))
		}
	}
}

func TestStorage_ConcurrentReadsWritesAndCleanup(t *testing.T) {
	storage := observability.NewStorage(t.TempDir())
	today := time.Now().UTC().Format("20060102")
	nowRFC := time.Now().UTC().Format(time.RFC3339)

	const writers = 6
	const readers = 6
	const iterations = 15

	var wg sync.WaitGroup
	wg.Add(writers + readers + 1)

	for w := 0; w < writers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				if err := storage.Write(observability.MetricRecord{
					Timestamp: nowRFC,
					TargetID:  "race-target",
					IsUp:      true,
					LatencyMs: float64(id*100 + i),
				}); err != nil {
					t.Errorf("concurrent write failed: %v", err)
				}
			}
		}(w)
	}

	for r := 0; r < readers; r++ {
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				recs, err := storage.Read("race-target", today)
				if err != nil {
					t.Errorf("concurrent read failed: %v", err)
				}
				for _, rec := range recs {
					if rec.TargetID != "race-target" {
						t.Errorf("unexpected corrupted record during concurrent read: %+v", rec)
					}
				}
			}
		}()
	}

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			if err := storage.Cleanup("race-target", 7); err != nil {
				t.Errorf("concurrent cleanup failed: %v", err)
			}
		}
	}()

	wg.Wait()

	finalRecs, err := storage.Read("race-target", today)
	if err != nil {
		t.Fatalf("final Read failed: %v", err)
	}
	if len(finalRecs) != writers*iterations {
		t.Fatalf("expected %d records after concurrent workload, got %d", writers*iterations, len(finalRecs))
	}
}
