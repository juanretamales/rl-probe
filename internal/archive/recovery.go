package archive

import (
	"bytes"
	"os"
)

// RecoverActiveFile scans a JSONL file and drops the last line if it doesn't end with a newline.
// This is critical for recovering from a crash where the last audit event was partially written.
func RecoverActiveFile(filepath string) error {
	info, err := os.Stat(filepath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // Nothing to recover
		}
		return err
	}

	if info.Size() == 0 {
		return nil
	}

	content, err := os.ReadFile(filepath)
	if err != nil {
		return err
	}

	if bytes.HasSuffix(content, []byte("\n")) {
		// File is clean
		return nil
	}

	// File is truncated, find the last newline
	lastNewlineIdx := bytes.LastIndexByte(content, '\n')
	if lastNewlineIdx == -1 {
		// No newline found, the single line is incomplete. Truncate the entire file.
		return os.WriteFile(filepath, []byte{}, 0644)
	}

	// Keep everything up to and including the last newline
	recoveredContent := content[:lastNewlineIdx+1]
	return os.WriteFile(filepath, recoveredContent, 0644)
}
