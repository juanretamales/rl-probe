package api

import (
	"encoding/json"
	"net/http"

	"rl-probe/internal/domain"
)

// HealthResponse represents the response for health checks
type HealthResponse struct {
	domain.ResponseEnvelope
	Status string `json:"status"`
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
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			sendError(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}
		// Currently always ready if running.
		// V1 might check if config is loaded correctly (which is true if server started).
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(HealthResponse{
			ResponseEnvelope: buildEnvelope(r, ""),
			Status:           "ready",
		})
	}
}
