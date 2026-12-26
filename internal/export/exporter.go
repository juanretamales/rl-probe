package export

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"rl-probe/internal/audit"
)

const defaultExportTimeout = 10 * time.Second

// Exporter defines the contract for exporting daily audit records to an external destination.
type Exporter interface {
	Name() string
	Export(ctx context.Context, date string, records []audit.Record) error
}

// marshalNDJSON encodes audit records as newline-delimited JSON.
func marshalNDJSON(records []audit.Record) ([]byte, error) {
	var buf bytes.Buffer
	for i, rec := range records {
		line, err := json.Marshal(rec)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal audit record %d: %w", i, err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}
