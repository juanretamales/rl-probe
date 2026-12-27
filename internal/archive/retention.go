package archive

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// CleanupExpiredSegments removes sealed segment files (.jsonl and .manifest.json)
// older than retentionDays relative to now, while preserving at least the most
// recent sealed segment to maintain the cryptographic hash chain tip.
func CleanupExpiredSegments(archiveDir string, retentionDays int, now time.Time) (int, error) {
	if retentionDays <= 0 || strings.TrimSpace(archiveDir) == "" {
		return 0, nil
	}
	entries, err := os.ReadDir(archiveDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}

	type sealedPair struct {
		manifestPath string
		dataPath     string
		closedAt     time.Time
	}

	var sealed []sealedPair
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".manifest.json") {
			continue
		}
		mPath := filepath.Join(archiveDir, e.Name())
		raw, err := os.ReadFile(mPath)
		if err != nil {
			continue
		}
		var m Manifest
		if err := json.Unmarshal(raw, &m); err != nil || m.ClosedAt == "" {
			continue
		}
		closedAt, err := time.Parse(time.RFC3339, m.ClosedAt)
		if err != nil {
			continue
		}
		dataPath := strings.TrimSuffix(mPath, ".manifest.json") + ".jsonl"
		sealed = append(sealed, sealedPair{
			manifestPath: mPath,
			dataPath:     dataPath,
			closedAt:     closedAt,
		})
	}

	if len(sealed) <= 1 {
		return 0, nil
	}

	sort.Slice(sealed, func(i, j int) bool {
		return sealed[i].closedAt.Before(sealed[j].closedAt)
	})

	cutoff := now.AddDate(0, 0, -retentionDays)
	removed := 0
	// Always keep the newest segment (index len(sealed)-1) as the chain tip.
	for i := 0; i < len(sealed)-1; i++ {
		if sealed[i].closedAt.Before(cutoff) {
			_ = os.Remove(sealed[i].dataPath)
			if err := os.Remove(sealed[i].manifestPath); err == nil {
				removed++
			}
		}
	}
	return removed, nil
}
