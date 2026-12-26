package api

import (
	"encoding/json"
	"net/http"

	"rl-probe/internal/config"
)

// SettingsHandler handles GET /v1/settings
// @Summary      Get settings
// @Description  Returns the safe configuration loaded in the probe, with all secrets redacted.
// @Tags         settings
// @Produce      json
// @Success      200  {object}  map[string]any
// @Security     BearerAuth
// @Router       /settings [get]
func SettingsHandler(cfg *config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		env := buildEnvelope(r, cfg.Probe.ID)
		safeCfg := map[string]any{
			"api_version":   env.APIVersion,
			"probe_version": env.ProbeVersion,
			"request_id":    env.RequestID,
			"probe_id":      env.ProbeID,
			"probe": map[string]any{
				"id": cfg.Probe.ID,
			},
			"server": map[string]any{
				"listen_address": cfg.Server.ListenAddress,
				"port":           cfg.Server.Port,
			},
			"security": map[string]any{
				"allowed_sources": cfg.Security.AllowedSources,
				"authentication": map[string]any{
					"mode":                   cfg.Security.Authentication.Mode,
					"max_clock_skew_seconds": cfg.Security.Authentication.MaxClockSkewSeconds,
				},
			},
			"audit": map[string]any{
				"mode":         cfg.Audit.Mode,
				"failure_mode": cfg.Audit.FailureMode,
				"archive_dir":  cfg.Audit.ArchiveDir,
			},
		}

		var safeTargets []map[string]any
		for _, t := range cfg.Targets {
			safeTargets = append(safeTargets, map[string]any{
				"id":           t.ID,
				"connector":    t.Connector,
				"host":         t.Host,
				"port":         t.Port,
				"database":     t.Database,
				"user":         t.User,
				"service_name": t.ServiceName,
				"scope":        t.Scope,
				"capabilities": t.Capabilities,
			})
		}
		safeCfg["targets"] = safeTargets

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(safeCfg)
	}
}
