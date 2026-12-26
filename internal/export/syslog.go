package export

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"rl-probe/internal/audit"
)

// SyslogExporter sends audit records formatted as RFC 5424 messages over TCP or UDP.
type SyslogExporter struct {
	endpoint string
	protocol string
	timeout  time.Duration
	hostname string
	appName  string
}

// NewSyslogExporter creates a new RFC 5424 syslog exporter.
func NewSyslogExporter(endpoint, protocol string, timeout time.Duration) (*SyslogExporter, error) {
	if endpoint == "" {
		return nil, fmt.Errorf("syslog endpoint is required")
	}
	proto := strings.ToLower(strings.TrimSpace(protocol))
	if proto == "" {
		proto = "tcp"
	}
	if proto != "tcp" && proto != "udp" {
		return nil, fmt.Errorf("unsupported syslog protocol %q: must be tcp or udp", protocol)
	}
	if timeout <= 0 {
		timeout = defaultExportTimeout
	}

	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "rl-probe"
	}

	return &SyslogExporter{
		endpoint: endpoint,
		protocol: proto,
		timeout:  timeout,
		hostname: hostname,
		appName:  "rl-probe",
	}, nil
}

// Name returns the exporter identifier.
func (e *SyslogExporter) Name() string {
	return "syslog"
}

// Export formats each record as RFC 5424 and transmits it to the configured syslog endpoint.
func (e *SyslogExporter) Export(ctx context.Context, _ string, records []audit.Record) error {
	if len(records) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	dialer := net.Dialer{Timeout: e.timeout}
	conn, err := dialer.DialContext(ctx, e.protocol, e.endpoint)
	if err != nil {
		return fmt.Errorf("syslog dial failed: %w", err)
	}
	defer conn.Close()

	deadline := time.Now().Add(e.timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return fmt.Errorf("syslog failed to set write deadline: %w", err)
	}

	for i, rec := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		msg, err := e.formatRFC5424(rec)
		if err != nil {
			return fmt.Errorf("syslog format record %d failed: %w", i, err)
		}
		if e.protocol == "tcp" {
			msg += "\n"
		}
		if _, err := conn.Write([]byte(msg)); err != nil {
			return fmt.Errorf("syslog write failed at record %d: %w", i, err)
		}
	}

	return nil
}

func (e *SyslogExporter) formatRFC5424(rec audit.Record) (string, error) {
	payload, err := json.Marshal(rec)
	if err != nil {
		return "", err
	}

	ts := rec.Timestamp
	if ts == "" {
		ts = time.Now().UTC().Format(time.RFC3339)
	}
	msgID := rec.EventID
	if msgID == "" {
		msgID = "-"
	}

	// PRI 110 = facility 13 (log audit) * 8 + severity 6 (informational)
	return fmt.Sprintf("<110>1 %s %s %s - %s - %s",
		ts, e.hostname, e.appName, msgID, string(payload)), nil
}
