package archive_test

import (
	"os"
	"path/filepath"
	"testing"

	"rl-probe/internal/archive"
)

func TestRecoverActiveFile_Clean(t *testing.T) {
	tempDir := t.TempDir()
	activeFile := filepath.Join(tempDir, "audit-active.jsonl")

	content := `{"event_id":"evt-1"}
{"event_id":"evt-2"}
`
	os.WriteFile(activeFile, []byte(content), 0644)

	err := archive.RecoverActiveFile(activeFile)
	if err != nil {
		t.Fatalf("expected no error during recovery, got %v", err)
	}

	recoveredContent, _ := os.ReadFile(activeFile)
	if string(recoveredContent) != content {
		t.Errorf("expected clean file to remain unchanged, got:\n%s", string(recoveredContent))
	}
}

func TestRecoverActiveFile_Truncated(t *testing.T) {
	tempDir := t.TempDir()
	activeFile := filepath.Join(tempDir, "audit-active.jsonl")

	content := `{"event_id":"evt-1"}
{"event_id":"evt-2"}
{"event_id":"evt-3", "incomplete": tr`

	os.WriteFile(activeFile, []byte(content), 0644)

	err := archive.RecoverActiveFile(activeFile)
	if err != nil {
		t.Fatalf("expected no error during recovery, got %v", err)
	}

	recoveredContent, _ := os.ReadFile(activeFile)
	
	expectedContent := `{"event_id":"evt-1"}
{"event_id":"evt-2"}
`
	if string(recoveredContent) != expectedContent {
		t.Errorf("expected truncated line to be removed, got:\n%s", string(recoveredContent))
	}
}

func TestRecoverActiveFile_Empty(t *testing.T) {
	tempDir := t.TempDir()
	activeFile := filepath.Join(tempDir, "audit-active.jsonl")

	os.WriteFile(activeFile, []byte(""), 0644)

	err := archive.RecoverActiveFile(activeFile)
	if err != nil {
		t.Fatalf("expected no error for empty file, got %v", err)
	}

	recoveredContent, _ := os.ReadFile(activeFile)
	if len(recoveredContent) != 0 {
		t.Errorf("expected empty file to remain empty, got length %d", len(recoveredContent))
	}
}

func TestRecoverActiveFile_SingleTruncatedLine(t *testing.T) {
	tempDir := t.TempDir()
	activeFile := filepath.Join(tempDir, "audit-active.jsonl")

	os.WriteFile(activeFile, []byte(`{"event_id":"ev`), 0644)

	err := archive.RecoverActiveFile(activeFile)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	recoveredContent, _ := os.ReadFile(activeFile)
	if len(recoveredContent) != 0 {
		t.Errorf("expected file to be empty after recovering single truncated line, got length %d", len(recoveredContent))
	}
}
