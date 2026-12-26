package api

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"rl-probe/internal/config"
	"rl-probe/internal/domain"
)

// AuditLogsHandler serves the daily audit logs and calculates metrics dynamically
// @Summary Get audit logs
// @Description Retrieve daily audit logs and basic metrics. If date is not provided, uses today's date.
// @Tags Audit
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param date query string false "Date in YYYYMMDD format (e.g., 20260725)"
// @Success 200 {object} domain.AuditLogResponse
// @Failure 401 {object} domain.ProbeError
// @Failure 404 {object} domain.ProbeError
// @Router /v1/logs [get]
func AuditLogsHandler(cfg *config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			sendError(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}

		dateStr := r.URL.Query().Get("date")
		if dateStr == "" {
			dateStr = time.Now().UTC().Format("20060102")
		} else if !isValidDateParam(dateStr) {
			sendError(w, "Invalid date parameter: expected YYYYMMDD", http.StatusBadRequest)
			return
		}

		env := buildEnvelope(r, cfg.Probe.ID)
		filename := fmt.Sprintf("audit_%s.log", dateStr)
		fullPath := filepath.Join(cfg.Audit.LogDir, filename)

		file, err := os.Open(fullPath)
		if err != nil {
			if os.IsNotExist(err) {
				sendJSON(w, http.StatusOK, domain.AuditLogResponse{
					ResponseEnvelope: env,
					Date:             dateStr,
					Metrics: domain.AuditMetrics{
						EventsBySourceIP: make(map[string]int),
						EventsByEndpoint: make(map[string]int),
					},
					Records: []domain.AuditRecordDTO{},
				})
				return
			}
			sendError(w, "Failed to read logs", http.StatusInternalServerError)
			return
		}
		defer file.Close()

		reader := csv.NewReader(file)
		reader.Comma = ';'
		// To allow lines with more/fewer fields if historical variations exist
		reader.FieldsPerRecord = -1

		records, err := reader.ReadAll()
		if err != nil {
			sendError(w, "Failed to parse CSV logs", http.StatusInternalServerError)
			return
		}

		metrics := domain.AuditMetrics{
			EventsBySourceIP: make(map[string]int),
			EventsByEndpoint: make(map[string]int),
		}

		var dtos []domain.AuditRecordDTO
		for _, row := range records {
			if len(row) < 8 {
				continue // Skip malformed rows
			}

			eventID := row[0]
			timestamp := row[1]
			sourceIP := row[2]
			endpoint := row[3]
			paramsStr := row[4]
			keyID := row[5]
			// sshKey := row[6]
			signature := row[7]

			var params map[string]any
			if paramsStr != "" {
				_ = json.Unmarshal([]byte(paramsStr), &params)
			}

			metrics.TotalEvents++
			metrics.EventsBySourceIP[sourceIP]++
			metrics.EventsByEndpoint[endpoint]++

			dtos = append(dtos, domain.AuditRecordDTO{
				EventID:    eventID,
				Timestamp:  timestamp,
				SourceIP:   sourceIP,
				Endpoint:   endpoint,
				Parameters: params,
				KeyID:      keyID,
				Signature:  signature,
			})
		}

		if dtos == nil {
			dtos = []domain.AuditRecordDTO{}
		}

		resp := domain.AuditLogResponse{
			ResponseEnvelope: env,
			Date:             dateStr,
			Metrics:          metrics,
			Records:          dtos,
		}

		sendJSON(w, http.StatusOK, resp)
	}
}

func sendError(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func sendJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(payload)
}
