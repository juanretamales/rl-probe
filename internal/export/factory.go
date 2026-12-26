package export

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"rl-probe/internal/audit"
	"rl-probe/internal/config"
	"rl-probe/internal/domain"
)

// NewExporter builds the configured Exporter from AuditExportConfig.
func NewExporter(cfg config.AuditExportConfig) (Exporter, error) {
	if !cfg.Enabled {
		return nil, fmt.Errorf("audit export is disabled in configuration")
	}

	timeout := time.Duration(cfg.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = defaultExportTimeout
	}

	switch cfg.Destination {
	case "syslog":
		return NewSyslogExporter(cfg.Endpoint, cfg.Protocol, timeout)
	case "siem":
		var token string
		if cfg.TokenEnv != "" {
			token = os.Getenv(cfg.TokenEnv)
			if token == "" {
				return nil, fmt.Errorf("siem token environment variable %q is not set", cfg.TokenEnv)
			}
		}
		return NewSIEMExporter(cfg.Endpoint, token, timeout)
	case "s3":
		accessKey := os.Getenv(cfg.AccessKeyEnv)
		if accessKey == "" {
			return nil, fmt.Errorf("s3 access key environment variable %q is not set", cfg.AccessKeyEnv)
		}
		secretKey := os.Getenv(cfg.SecretKeyEnv)
		if secretKey == "" {
			return nil, fmt.Errorf("s3 secret key environment variable %q is not set", cfg.SecretKeyEnv)
		}
		return NewS3Exporter(cfg.Endpoint, cfg.Bucket, cfg.Prefix, cfg.Region, accessKey, secretKey, timeout)
	default:
		return nil, fmt.Errorf("unsupported audit export destination: %s", cfg.Destination)
	}
}

// ResolveDate validates date (YYYYMMDD) or returns today's UTC date in YYYYMMDD format.
func ResolveDate(date string) (string, error) {
	if date == "" {
		return time.Now().UTC().Format("20060102"), nil
	}
	if _, err := time.Parse("20060102", date); err != nil {
		return "", fmt.Errorf("invalid date %q: expected YYYYMMDD format", date)
	}
	return date, nil
}

type csvRecordParams struct {
	Target         string                    `json:"target"`
	RequestedCaps  []string                  `json:"requested_capabilities"`
	AllowedCaps    []string                  `json:"allowed_capabilities"`
	DeniedCaps     []domain.CapabilityDenial `json:"denied_capabilities"`
	RequestedScope map[string]any            `json:"requested_scope"`
	EffectiveScope map[string]any            `json:"effective_scope"`
	FinalState     string                    `json:"final_state"`
	StatusCode     int                       `json:"status_code"`
	Duration       string                    `json:"duration"`
	ResponseSize   int                       `json:"response_size"`
	ResponseBody   string                    `json:"response_body"`
}

// LoadDailyRecords reads local semicolon-delimited daily audit records for the given YYYYMMDD date.
func LoadDailyRecords(logDir, date string) ([]audit.Record, error) {
	resolvedDate, err := ResolveDate(date)
	if err != nil {
		return nil, err
	}
	if logDir == "" {
		logDir = "logs"
	}

	path := filepath.Join(logDir, fmt.Sprintf("audit_%s.log", resolvedDate))
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("failed to open audit log %s: %w", path, err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	reader.Comma = ';'
	reader.FieldsPerRecord = -1

	var records []audit.Record
	for lineNum := 1; ; lineNum++ {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("failed to parse audit log %s at line %d: %w", path, lineNum, err)
		}
		if len(row) < 6 {
			return nil, fmt.Errorf("malformed audit row in %s at line %d: expected at least 6 columns, got %d", path, lineNum, len(row))
		}

		rec := audit.Record{
			EventID:   row[0],
			Timestamp: row[1],
			SourceIP:  row[2],
			Endpoint:  row[3],
			KeyID:     row[5],
		}

		if row[4] != "" {
			var p csvRecordParams
			if err := json.Unmarshal([]byte(row[4]), &p); err != nil {
				return nil, fmt.Errorf("failed to decode audit params in %s at line %d: %w", path, lineNum, err)
			}
			rec.Target = p.Target
			rec.RequestedCaps = p.RequestedCaps
			rec.AllowedCaps = p.AllowedCaps
			rec.DeniedCaps = p.DeniedCaps
			rec.RequestedScope = p.RequestedScope
			rec.EffectiveScope = p.EffectiveScope
			rec.FinalState = p.FinalState
			rec.StatusCode = p.StatusCode
			rec.Duration = p.Duration
			rec.ResponseSize = p.ResponseSize
			if p.ResponseBody != "" {
				rec.ResponseBody = []byte(p.ResponseBody)
			}
		}

		records = append(records, rec)
	}

	return records, nil
}
