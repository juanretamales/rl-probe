package api

import (
	"encoding/json"
	"net/http"

	"rl-probe/internal/domain"
)

// HealthResponse represents the response for health checks
type HealthResponse struct {
	domain.ResponseEnvelope
	Status        string `json:"status"`
	MinRLVersion  string `json:"min_rl_version,omitempty"`
	ConfigVersion string `json:"config_version,omitempty"`
}

// LiveHandler returns 200 OK indicating the process is running
// @Summary      Liveness Check
// @Description  Check if the API is running
// @Tags         health
// @Produce      json
// @Success      200  {object}  HealthResponse
// @Router       /health/live [get]
func LiveHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			sendError(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(HealthResponse{
			ResponseEnvelope: buildEnvelope(r, ""),
			Status:           "ok",
		})
	}
}

// ReadyHandler returns 200 OK indicating the service is ready to accept requests.
// In the future, this should check if internal components (like DB connections) are healthy.
// @Summary      Readiness Check
// @Description  Check if the service is ready to accept requests
// @Tags         health
// @Produce      json
// @Success      200  {object}  HealthResponse
// @Router       /health/ready [get]
func ReadyHandler() http.HandlerFunc {
	return ReadyHandlerWithInfo("", "")
}

// ReadyHandlerWithInfo returns 200 OK with compatibility metadata (min_rl_version, config_version).
func ReadyHandlerWithInfo(minRLVersion, configVersion string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			sendError(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}
		if minRLVersion != "" {
			w.Header().Set("X-Probe-Min-RL-Version", minRLVersion)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(HealthResponse{
			ResponseEnvelope: buildEnvelope(r, ""),
			Status:           "ready",
			MinRLVersion:     minRLVersion,
			ConfigVersion:    configVersion,
		})
	}
}
