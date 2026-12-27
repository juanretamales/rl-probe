package api

import (
	"encoding/json"
	"net/http"
	"sort"
	"time"

	"rl-probe/internal/audit"
	"rl-probe/internal/domain"
	"rl-probe/internal/policy"
)

// UsersHandler handles the POST /v1/users endpoint
// @Summary      Get Database Users
// @Description  Evaluates capabilities and policies, then queries database users and permissions.
// @Tags         users
// @Accept       json
// @Produce      json
// @Param        query  body      domain.QueryRequest  true  "Query Request"
// @Success      200    {object}  domain.UsersResponse
// @Security     BearerAuth
// @Router       /users [post]
func UsersHandler(engine *policy.Engine, logger *audit.Logger, registry ConnectorRegistry) http.HandlerFunc {
	return UsersHandlerWithOptions(engine, logger, registry, QueryOptions{})
}

// UsersHandlerWithOptions handles POST /v1/users with optional pagination and concurrency limits.
func UsersHandlerWithOptions(engine *policy.Engine, logger *audit.Logger, registry ConnectorRegistry, opts QueryOptions) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		if r.Method != http.MethodPost {
			writeError(w, domain.NewError(domain.ErrInternalError, "method not allowed", nil), http.StatusMethodNotAllowed)
			return
		}

		if opts.Limiter != nil {
			if !opts.Limiter.TryAcquire() {
				writeError(w, domain.NewError(domain.ErrRateLimited, "too many concurrent queries", nil), http.StatusTooManyRequests)
				return
			}
			defer opts.Limiter.Release()
		}

		var req domain.QueryRequest
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			writeError(w, domain.NewError(domain.ErrInternalError, "invalid request body", err), http.StatusBadRequest)
			return
		}

		// Force the users capability request
		req.Resources = []string{"users"}

		// 1. Evaluate Capabilities & Policies
		partialResp, err := engine.EvaluateCapabilities(req)
		if err != nil {
			// e.g. Target Not Found
			writeError(w, err, http.StatusNotFound)
			return
		}

		// Check if users capability is allowed
		var usersAllowed bool
		for _, cap := range partialResp.ReturnedCapabilities {
			if cap == "users" {
				usersAllowed = true
				break
			}
		}

		env := buildEnvelope(r, engine.ProbeID())

		if !usersAllowed {
			// Capability denied
			finalResp := domain.UsersResponse{
				ResponseEnvelope:     env,
				Target:               partialResp.Target,
				Partial:              partialResp.Partial,
				ReturnedCapabilities: partialResp.ReturnedCapabilities,
				DeniedCapabilities:   partialResp.DeniedCapabilities,
				Users:                nil,
			}
			respBytes, _ := json.Marshal(finalResp)
			if err := writeAuditLog(r, logger, env, req, partialResp, nil, "success", http.StatusOK, start, respBytes); err != nil {
				writeError(w, err, http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write(respBytes)
			return
		}

		effectiveScope, err := engine.EvaluateScope(req)
		if err != nil {
			writeError(w, err, http.StatusInternalServerError)
			return
		}

		// 2. Fetch Connector
		connector, err := registry.GetConnector(req.Target)
		if err != nil || connector == nil {
			writeError(w, domain.NewError(domain.ErrConnectivityError, "connector not found or failed to initialize", err), http.StatusInternalServerError)
			return
		}

		// 3. Execute allowed queries
		ctx := r.Context()
		users, err := connector.DiscoverUsers(ctx, effectiveScope)
		if err != nil {
			writeError(w, err, http.StatusInternalServerError)
			return
		}

		var pageMeta *domain.PaginationMeta
		if limit, offset, active := resolvePageBounds(req.Limit, req.Offset, opts); active {
			sort.Slice(users, func(i, j int) bool { return users[i].Username < users[j].Username })
			sIdx, eIdx, pm := paginateRange(len(users), limit, offset)
			pageMeta = pm
			users = users[sIdx:eIdx]
		}

		// 4. Construct Final Response
		finalResp := domain.UsersResponse{
			ResponseEnvelope:     env,
			Target:               partialResp.Target,
			Partial:              partialResp.Partial,
			ReturnedCapabilities: partialResp.ReturnedCapabilities,
			DeniedCapabilities:   partialResp.DeniedCapabilities,
			Pagination:           pageMeta,
			Users:                users,
		}

		respBytes, _ := json.Marshal(finalResp)

		// 5. Audit Logging (respects fail_closed: abort response if audit write fails)
		if err := writeAuditLog(r, logger, env, req, partialResp, effectiveScope, "success", http.StatusOK, start, respBytes); err != nil {
			writeError(w, err, http.StatusInternalServerError)
			return
		}

		// 6. Send Response
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write(respBytes)
	}
}

func writeAuditLog(r *http.Request, logger *audit.Logger, env domain.ResponseEnvelope, req domain.QueryRequest, partialResp *domain.PartialResponse, effectiveScope map[string]any, state string, status int, start time.Time, respBytes []byte) error {
	if logger == nil {
		return nil
	}
	auditRec := audit.Record{
		Timestamp:      time.Now().UTC().Format(time.RFC3339),
		EventID:        "evt-" + time.Now().Format("20060102150405"),
		RequestID:      env.RequestID,
		ProbeID:        env.ProbeID,
		Endpoint:       "/v1/users",
		Method:         "POST",
		Target:         req.Target,
		RequestedCaps:  req.Resources,
		AllowedCaps:    partialResp.ReturnedCapabilities,
		DeniedCaps:     partialResp.DeniedCapabilities,
		RequestedScope: req.Scope,
		EffectiveScope: effectiveScope,
		FinalState:     state,
		StatusCode:     status,
		Duration:       time.Since(start).String(),
		ResponseBody:   respBytes,
	}
	return logger.Write(auditRec)
}
