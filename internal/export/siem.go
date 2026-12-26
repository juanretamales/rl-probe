package export

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"rl-probe/internal/audit"
)

// SIEMExporter sends audit records as an NDJSON batch over HTTP POST with optional Bearer auth.
type SIEMExporter struct {
	endpoint string
	token    string
	client   *http.Client
}

// NewSIEMExporter creates a new HTTP SIEM exporter.
func NewSIEMExporter(endpoint, token string, timeout time.Duration) (*SIEMExporter, error) {
	if endpoint == "" {
		return nil, fmt.Errorf("siem endpoint is required")
	}
	if timeout <= 0 {
		timeout = defaultExportTimeout
	}

	return &SIEMExporter{
		endpoint: endpoint,
		token:    token,
		client:   &http.Client{Timeout: timeout},
	}, nil
}

// Name returns the exporter identifier.
func (e *SIEMExporter) Name() string {
	return "siem"
}

// Export marshals records to NDJSON and POSTs them to the SIEM endpoint.
func (e *SIEMExporter) Export(ctx context.Context, _ string, records []audit.Record) error {
	if len(records) == 0 {
		return nil
	}

	payload, err := marshalNDJSON(records)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("siem failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if e.token != "" {
		req.Header.Set("Authorization", "Bearer "+e.token)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return fmt.Errorf("siem request failed: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("siem export failed with HTTP status %d", resp.StatusCode)
	}

	return nil
}
