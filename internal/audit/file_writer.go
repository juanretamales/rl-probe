package audit

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// DailyFileWriter implements io.Writer and rotates files daily
type DailyFileWriter struct {
	mu             sync.Mutex
	dir            string
	filenameFormat string
	currentDate    string
	file           *os.File
}

// NewDailyFileWriter creates a new writer that logs to dir/filenameFormat (e.g. audit_%s.log)
func NewDailyFileWriter(dir, filenameFormat string) (*DailyFileWriter, error) {
	if dir == "" {
		dir = "logs"
	}
	if filenameFormat == "" {
		filenameFormat = "audit_%s.log"
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create log directory: %w", err)
	}

	w := &DailyFileWriter{
		dir:            dir,
		filenameFormat: filenameFormat,
	}

	if err := w.rotate(); err != nil {
		return nil, err
	}

	return w, nil
}

// Write writes data to the file, rotating it if the date changed
func (w *DailyFileWriter) Write(p []byte) (n int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	nowDate := time.Now().Format("20060102")
	if nowDate != w.currentDate {
		if err := w.rotateLocked(nowDate); err != nil {
			return 0, err
		}
	}

	return w.file.Write(p)
}

// rotate acquires the lock and rotates the file
func (w *DailyFileWriter) rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.rotateLocked(time.Now().Format("20060102"))
}

// rotateLocked assumes the lock is held
func (w *DailyFileWriter) rotateLocked(nowDate string) error {
	if w.file != nil {
		w.file.Close()
	}

	filename := fmt.Sprintf(w.filenameFormat, nowDate)
	fullPath := filepath.Join(w.dir, filename)

	file, err := os.OpenFile(fullPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("failed to open log file %s: %w", fullPath, err)
	}

	w.file = file
	w.currentDate = nowDate

	return nil
}

// Close closes the underlying file
func (w *DailyFileWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file != nil {
		return w.file.Close()
	}
	return nil
}
