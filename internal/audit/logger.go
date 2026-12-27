package audit

import (
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"rl-probe/internal/domain"
)

// Record represents a single audit event as defined in PLANNING.md 11.2
type Record struct {
	Timestamp            string         `json:"timestamp"`
	EventID              string         `json:"event_id"`
	RequestID            string         `json:"request_id,omitempty"`
	ProbeID              string         `json:"probe_id,omitempty"`
	KeyID                string         `json:"key_id,omitempty"`
	SourceIP             string         `json:"source_ip,omitempty"`
	Endpoint             string         `json:"endpoint,omitempty"`
	Method               string         `json:"method,omitempty"`
	Target               string         `json:"target,omitempty"`
	RequestedCaps        []string       `json:"requested_capabilities,omitempty"`
	AllowedCaps          []string       `json:"allowed_capabilities,omitempty"`
	DeniedCaps           []domain.CapabilityDenial `json:"denied_capabilities,omitempty"`
	RequestedScope       map[string]any `json:"requested_scope,omitempty"`
	EffectiveScope       map[string]any `json:"effective_scope,omitempty"`
	FinalState           string         `json:"final_state,omitempty"`
	StatusCode           int            `json:"status_code,omitempty"`
	ReturnedRecordsCount int            `json:"returned_records_count,omitempty"`
	ResponseSize         int            `json:"response_size,omitempty"`
	Duration             string         `json:"duration,omitempty"`
	ResponseArchived     bool           `json:"response_archived"`
	ResponseBody         []byte         `json:"-"` // Handled conditionally
	ResponseHash         string         `json:"response_hash,omitempty"`
}

type logItem struct {
	record Record
	done   chan error
}

// Logger handles writing audit records safely and formatting them.
type Logger struct {
	writer                 io.Writer
	shadowWriter           io.Writer
	mode                   string
	failureMode            string
	capabilityFailureModes map[string]string
	mu                     sync.RWMutex
	ch                     chan logItem
	wg                     sync.WaitGroup
	quit                   chan struct{}
	closeOnce              sync.Once
	lastSignature          string
}

// NewLogger creates a new audit Logger.
// mode can be "none", "metadata", or "full"
// failureMode can be "fail_open" or "fail_closed"
func NewLogger(writer io.Writer, shadowWriter io.Writer, initialSignature, mode, failureMode string) *Logger {
	l := &Logger{
		writer:        writer,
		shadowWriter:  shadowWriter,
		mode:          mode,
		failureMode:   failureMode,
		ch:            make(chan logItem, 10000), // Buffer for 10k records
		quit:          make(chan struct{}),
		lastSignature: initialSignature,
	}

	l.wg.Add(1)
	go l.run()

	return l
}

// SetCapabilityFailureModes configures per-capability fail_open / fail_closed overrides.
func (l *Logger) SetCapabilityFailureModes(modes map[string]string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(modes) == 0 {
		l.capabilityFailureModes = nil
		return
	}
	cp := make(map[string]string, len(modes))
	for k, v := range modes {
		cp[k] = v
	}
	l.capabilityFailureModes = cp
}

func (l *Logger) effectiveFailureMode(record Record) string {
	l.mu.RLock()
	modes := l.capabilityFailureModes
	l.mu.RUnlock()
	if len(modes) == 0 {
		return l.failureMode
	}
	allOpen := true
	matched := false
	for _, capName := range append(append([]string{}, record.RequestedCaps...), record.AllowedCaps...) {
		if m, ok := modes[capName]; ok {
			matched = true
			if m == "fail_closed" {
				return "fail_closed"
			}
			if m != "fail_open" {
				allOpen = false
			}
		} else {
			allOpen = false
		}
	}
	if matched && allOpen {
		return "fail_open"
	}
	return l.failureMode
}

func (l *Logger) run() {
	defer l.wg.Done()
	csvWriter := csv.NewWriter(l.writer)
	csvWriter.Comma = ';'

	for {
		select {
		case item := <-l.ch:
			syncFlush := item.done != nil || len(l.ch) == 0
			err := l.processRecord(csvWriter, item.record, syncFlush)
			if item.done != nil {
				item.done <- err
			}
		case <-l.quit:
			// Drain remaining records before exiting
			for {
				select {
				case item := <-l.ch:
					err := l.processRecord(csvWriter, item.record, true)
					if item.done != nil {
						item.done <- err
					}
				default:
					csvWriter.Flush()
					return
				}
			}
		}
	}
}

func (l *Logger) processRecord(csvWriter *csv.Writer, record Record, flush bool) error {
	if l.mode == "none" {
		return nil
	}

	params := map[string]any{
		"target":                 record.Target,
		"requested_capabilities": record.RequestedCaps,
		"allowed_capabilities":   record.AllowedCaps,
		"denied_capabilities":    record.DeniedCaps,
		"requested_scope":        record.RequestedScope,
		"effective_scope":        record.EffectiveScope,
		"final_state":            record.FinalState,
		"status_code":            record.StatusCode,
		"duration":               record.Duration,
		"response_size":          record.ResponseSize,
	}

	if l.mode == "full" && len(record.ResponseBody) > 0 {
		params["response_body"] = string(RedactJSON(record.ResponseBody))
	}

	paramsBytes, _ := json.Marshal(params)

	// Cryptographic Chaining
	rowData := record.EventID + record.Timestamp + record.SourceIP + record.Endpoint + string(paramsBytes) + record.KeyID
	hashInput := l.lastSignature + rowData
	h := sha256.Sum256([]byte(hashInput))
	signature := hex.EncodeToString(h[:])

	row := []string{
		record.EventID,
		record.Timestamp,
		record.SourceIP,
		record.Endpoint,
		string(paramsBytes),
		record.KeyID,
		"", // Placeholder for SSH Key
		signature,
	}

	if err := csvWriter.Write(row); err != nil {
		return l.handleFailureFor(record, fmt.Errorf("failed to write audit log CSV: %w", err))
	}
	if flush {
		csvWriter.Flush()
		if err := csvWriter.Error(); err != nil {
			return l.handleFailureFor(record, fmt.Errorf("failed to flush audit log CSV: %w", err))
		}
	}

	if l.shadowWriter != nil {
		shadowLine := fmt.Sprintf("%s;%s\n", record.EventID, signature)
		if _, err := l.shadowWriter.Write([]byte(shadowLine)); err != nil {
			return l.handleFailureFor(record, fmt.Errorf("failed to write shadow log: %w", err))
		}
	}

	l.lastSignature = signature
	return nil
}

// Write outputs the record to the underlying channel.
// In fail_closed mode, Write waits for flush confirmation and returns an error if persistence fails.
func (l *Logger) Write(record Record) error {
	if l.mode == "none" {
		return nil
	}

	select {
	case <-l.quit:
		return l.handleFailureFor(record, fmt.Errorf("audit logger is closed, dropping record %s", record.EventID))
	default:
	}

	var done chan error
	if l.effectiveFailureMode(record) == "fail_closed" {
		done = make(chan error, 1)
	}
	item := logItem{
		record: record,
		done:   done,
	}

	select {
	case l.ch <- item:
		if done != nil {
			select {
			case err := <-done:
				return err
			case <-l.quit:
				return l.handleFailureFor(record, fmt.Errorf("audit logger closed while writing record %s", record.EventID))
			}
		}
		return nil
	default:
		return l.handleFailureFor(record, fmt.Errorf("audit log queue is full, dropping record %s", record.EventID))
	}
}

// Close gracefully waits for all pending logs to be written.
func (l *Logger) Close() {
	l.closeOnce.Do(func() {
		close(l.quit)
	})
	l.wg.Wait()
}

func (l *Logger) handleFailure(err error) error {
	if l.failureMode == "fail_closed" {
		return domain.NewError(domain.ErrAuditWriteError, "audit log write failed", err)
	}
	return nil
}

func (l *Logger) handleFailureFor(record Record, err error) error {
	if l.effectiveFailureMode(record) == "fail_closed" {
		return domain.NewError(domain.ErrAuditWriteError, "audit log write failed", err)
	}
	return nil
}
