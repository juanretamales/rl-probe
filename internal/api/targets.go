package api

import (
	"encoding/json"
	"net/http"

	"rl-probe/internal/policy"
)

// TargetsHandler handles GET /v1/targets
// @Summary      List Targets
// @Description  Returns a list of visible targets based on the current configuration and policy.
// @Tags         targets
// @Produce      json
// @Success      200  {object}  map[string]any
// @Security     BearerAuth
// @Router       /targets [get]
func TargetsHandler(engine *policy.Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		targets := engine.GetVisibleTargets()
		env := buildEnvelope(r, engine.ProbeID())

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]any{
			"api_version":   env.APIVersion,
			"probe_version": env.ProbeVersion,
			"request_id":    env.RequestID,
			"probe_id":      env.ProbeID,
			"targets":       targets,
		})
	}
}
