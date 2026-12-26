package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"rl-probe/internal/config"
	"rl-probe/internal/domain"
	"rl-probe/internal/observability"
)

type MetricsResponse struct {
	domain.ResponseEnvelope
	TargetID     string                       `json:"target_id"`
	Date         string                       `json:"date"`
	Uptime       float64                      `json:"uptime_percentage"`
	TotalSamples int                          `json:"total_samples"`
	Samples      []observability.MetricRecord `json:"samples"`
}

// MetricsHandler serves metrics for a specific target
// @Summary Get target metrics
// @Description Retrieve metrics (like uptime and latency) for a specific target. Date is optional (YYYYMMDD).
// @Tags Metrics
// @Accept json
// @Produce json
// @Security BearerAuth
// @Param target_id path string true "Target ID"
// @Param date query string false "Date in YYYYMMDD format (e.g., 20260725)"
// @Success 200 {object} api.MetricsResponse
// @Failure 401 {object} domain.ProbeError
// @Failure 404 {object} domain.ProbeError
// @Router /v1/targets/{target_id}/metrics [get]
func MetricsHandler(storage *observability.Storage, poller *observability.Poller, cfg *config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Basic routing: /v1/targets/{target_id}/{subresource}
		parts := strings.Split(strings.TrimSuffix(r.URL.Path, "/"), "/")
		var targetID string
		var subresource string
		var hasExtraSegments bool
		for i, p := range parts {
			if p == "targets" && i+1 < len(parts) {
				targetID = parts[i+1]
				if i+2 < len(parts) {
					subresource = parts[i+2]
				}
				if i+3 < len(parts) {
					hasExtraSegments = true
				}
				break
			}
		}

		if targetID == "" {
			sendError(w, "Target ID is required", http.StatusBadRequest)
			return
		}

		if hasExtraSegments {
			sendError(w, "Method Not Allowed or Invalid Resource", http.StatusMethodNotAllowed)
			return
		}

		switch subresource {
		case "monitoring":
			if r.Method != http.MethodPut {
				w.Header().Set("Allow", http.MethodPut)
				sendError(w, "Method Not Allowed", http.StatusMethodNotAllowed)
				return
			}
			handleUpdateMonitoring(w, r, poller, targetID)
			return
		case "metrics":
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", http.MethodGet)
				sendError(w, "Method Not Allowed", http.StatusMethodNotAllowed)
				return
			}
		default:
			sendError(w, "Method Not Allowed or Invalid Resource", http.StatusMethodNotAllowed)
			return
		}

		// Validate that the target exists in config
		var targetFound bool
		for _, t := range cfg.Targets {
			if t.ID == targetID {
				targetFound = true
				break
			}
		}

		if !targetFound {
			sendError(w, "Target not found", http.StatusNotFound)
			return
		}

		dateStr := r.URL.Query().Get("date")
		if dateStr == "" {
			dateStr = time.Now().UTC().Format("20060102")
		} else if !isValidDateParam(dateStr) {
			sendError(w, "Invalid date parameter: expected YYYYMMDD", http.StatusBadRequest)
			return
		}

		records, err := storage.Read(targetID, dateStr)
		if err != nil {
			sendError(w, "Failed to read metrics", http.StatusInternalServerError)
			return
		}

		var totalSamples int
		var upSamples int
		for _, rec := range records {
			totalSamples++
			if rec.IsUp {
				upSamples++
			}
		}

		uptime := 0.0
		if totalSamples > 0 {
			uptime = (float64(upSamples) / float64(totalSamples)) * 100.0
		}

		if records == nil {
			records = []observability.MetricRecord{}
		}

		resp := MetricsResponse{
			ResponseEnvelope: buildEnvelope(r, cfg.Probe.ID),
			TargetID:         targetID,
			Date:             dateStr,
			Uptime:           uptime,
			TotalSamples:     totalSamples,
			Samples:          records,
		}

		sendJSON(w, http.StatusOK, resp)
	}
}

type MonitoringUpdateRequest struct {
	Enabled  bool   `json:"enabled"`
	Interval string `json:"interval"`
}

func handleUpdateMonitoring(w http.ResponseWriter, r *http.Request, poller *observability.Poller, targetID string) {
	var req MonitoringUpdateRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		sendError(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if err := poller.UpdateConfig(targetID, req.Enabled, req.Interval); err != nil {
		sendError(w, err.Error(), http.StatusInternalServerError)
		return
	}

	sendJSON(w, http.StatusOK, map[string]string{"message": "Monitoring updated successfully"})
}
