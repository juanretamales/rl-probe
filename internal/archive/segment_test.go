package archive_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"rl-probe/internal/archive"
)

func TestSegment_LifecycleAndManifest(t *testing.T) {
	tempDir := t.TempDir()
	activeFile := filepath.Join(tempDir, "audit-active.jsonl")

	segment := archive.NewSegment("probe-test", "20260720-000001", activeFile, "previous-hash-123", "secret-key")

	err := segment.Open()
	if err != nil {
		t.Fatalf("failed to open segment: %v", err)
	}

	// Write some dummy events
	segment.WriteEvent([]byte(`{"event_id":"evt-1"}` + "\n"))
	segment.WriteEvent([]byte(`{"event_id":"evt-2"}` + "\n"))

	// Close and seal
	manifest, err := segment.CloseAndSeal()
	if err != nil {
		t.Fatalf("failed to close and seal segment: %v", err)
	}

	if manifest.SegmentID != "20260720-000001" {
		t.Errorf("expected segment id 20260720-000001, got %s", manifest.SegmentID)
	}

	if manifest.Records != 2 {
		t.Errorf("expected 2 records, got %d", manifest.Records)
	}

	if manifest.PreviousSegmentHash != "previous-hash-123" {
		t.Errorf("expected previous hash 'previous-hash-123', got %s", manifest.PreviousSegmentHash)
	}

	if manifest.ContentSHA256 == "" {
		t.Error("expected content sha256 to be populated")
	}

	if manifest.Signature == "" {
		t.Error("expected signature to be populated")
	}

	// Verify the active file is closed and we have a sealed state
	// In a full implementation, it might compress to .gz, but for V1 MVP, sealing might just create the manifest
	
	// Read manifest file
	manifestPath := filepath.Join(tempDir, "audit-20260720-000001.manifest.json")
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("expected manifest file to exist: %v", err)
	}

	var parsedManifest archive.Manifest
	if err := json.Unmarshal(data, &parsedManifest); err != nil {
		t.Fatalf("failed to parse manifest json: %v", err)
	}

	if parsedManifest.ContentSHA256 != manifest.ContentSHA256 {
		t.Errorf("manifest file sha256 mismatch")
	}
}
