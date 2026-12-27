package archive

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCleanupExpiredSegments(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	writePair := func(name string, closedAt time.Time) {
		t.Helper()
		_ = os.WriteFile(filepath.Join(dir, name+".jsonl"), []byte(`{"id":1}`+"\n"), 0644)
		m, _ := json.Marshal(Manifest{
			SegmentID: name,
			ClosedAt:  closedAt.Format(time.RFC3339),
		})
		_ = os.WriteFile(filepath.Join(dir, name+".manifest.json"), m, 0644)
	}

	// seg1 and seg2 are older than 30 days; seg3 is newest (must be preserved as chain tip).
	writePair("seg1", now.AddDate(0, 0, -45))
	writePair("seg2", now.AddDate(0, 0, -31))
	writePair("seg3", now.AddDate(0, 0, -2))

	removed, err := CleanupExpiredSegments(dir, 30, now)
	if err != nil {
		t.Fatalf("CleanupExpiredSegments failed: %v", err)
	}
	if removed != 2 {
		t.Fatalf("expected 2 removed segments, got %d", removed)
	}
	if _, err := os.Stat(filepath.Join(dir, "seg3.manifest.json")); err != nil {
		t.Fatalf("expected newest segment seg3 to be preserved: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "seg1.manifest.json")); !os.IsNotExist(err) {
		t.Fatalf("expected seg1 to be removed")
	}
}
