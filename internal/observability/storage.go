package observability

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// MetricRecord represents a single ping or metric observation
type MetricRecord struct {
	Timestamp string  `json:"timestamp"`
	TargetID  string  `json:"target_id"`
	IsUp      bool    `json:"is_up"`
	LatencyMs float64 `json:"latency_ms"`
	Error     string  `json:"error,omitempty"`
}

// Storage handles local persistence of metrics in JSONL files per day
type Storage struct {
	baseDir string
	mu      sync.RWMutex
}

// NewStorage initializes a new metrics storage
func NewStorage(baseDir string) *Storage {
	return &Storage{
		baseDir: baseDir,
	}
}

// Write appends a metric record to the daily file
func (s *Storage) Write(record MetricRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, err := time.Parse(time.RFC3339, record.Timestamp)
	if err != nil {
		t = time.Now().UTC()
	}

	dateStr := t.Format("20060102")
	targetDir := filepath.Join(s.baseDir, record.TargetID)
	if err := os.MkdirAll(targetDir, 0755); err != nil {
		return err
	}

	filePath := filepath.Join(targetDir, fmt.Sprintf("%s.jsonl", dateStr))
	f, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	b, err := json.Marshal(record)
	if err != nil {
		return err
	}
	b = append(b, '\n')

	_, err = f.Write(b)
	return err
}

// Read fetch records for a target matching a specific date (YYYYMMDD)
func (s *Storage) Read(targetID string, dateStr string) ([]MetricRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	filePath := filepath.Join(s.baseDir, targetID, fmt.Sprintf("%s.jsonl", dateStr))

	f, err := os.Open(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return []MetricRecord{}, nil
		}
		return nil, err
	}
	defer f.Close()

	records := []MetricRecord{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec MetricRecord
		if err := json.Unmarshal([]byte(line), &rec); err == nil {
			records = append(records, rec)
		}
	}
	return records, scanner.Err()
}

// Cleanup removes files older than retentionDays
func (s *Storage) Cleanup(targetID string, retentionDays int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	targetDir := filepath.Join(s.baseDir, targetID)
	files, err := os.ReadDir(targetDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	cutoff := time.Now().UTC().AddDate(0, 0, -retentionDays)
	cutoffStr := cutoff.Format("20060102")

	for _, file := range files {
		if file.IsDir() || !strings.HasSuffix(file.Name(), ".jsonl") {
			continue
		}
		dateStr := strings.TrimSuffix(file.Name(), ".jsonl")
		if dateStr < cutoffStr {
			_ = os.Remove(filepath.Join(targetDir, file.Name()))
		}
	}
	return nil
}
