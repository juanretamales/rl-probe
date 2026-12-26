package api

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"rl-probe/internal/domain"
)

const (
	// APIVersion is the canonical API contract version returned in every response envelope.
	APIVersion = "v1"
	// ProbeVersion is the semantic version of RL Probe returned in every response envelope.
	ProbeVersion = "1.0.0"
	// DefaultProbeID is used as a fallback identifier when a handler is invoked without probe config or context.
	DefaultProbeID = "rl-probe"
)

var dateParamPattern = regexp.MustCompile(`^\d{8}$`)

// isValidDateParam enforces strict YYYYMMDD format and a valid calendar date,
// preventing path traversal or malformed file lookups.
func isValidDateParam(dateStr string) bool {
	if !dateParamPattern.MatchString(dateStr) {
		return false
	}
	_, err := time.Parse("20060102", dateStr)
	return err == nil
}

// buildEnvelope constructs the PLANNING.md §16 canonical response envelope.
func buildEnvelope(r *http.Request, probeID string) domain.ResponseEnvelope {
	reqID := ""
	if r != nil {
		if ctxVal, ok := r.Context().Value("request_id").(string); ok {
			reqID = strings.TrimSpace(ctxVal)
		}
		if reqID == "" {
			reqID = strings.TrimSpace(r.Header.Get("X-Request-ID"))
		}
	}
	if reqID == "" {
		reqID = generateRequestID()
	}

	resolvedProbeID := strings.TrimSpace(probeID)
	if resolvedProbeID == "" && r != nil {
		if ctxVal, ok := r.Context().Value("probe_id").(string); ok {
			resolvedProbeID = strings.TrimSpace(ctxVal)
		}
	}
	if resolvedProbeID == "" {
		resolvedProbeID = DefaultProbeID
	}

	return domain.ResponseEnvelope{
		APIVersion:   APIVersion,
		ProbeVersion: ProbeVersion,
		RequestID:    reqID,
		ProbeID:      resolvedProbeID,
	}
}

func generateRequestID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return "req-" + hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("req-%d", time.Now().UTC().UnixNano())
}
