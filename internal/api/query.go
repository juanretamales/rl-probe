package api

import (
	"encoding/json"
	"net/http"
	"sort"
	"time"

	"rl-probe/internal/audit"
	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
	"rl-probe/internal/policy"
)

// QueryResponse is the final unified response to RL Catalog
type QueryResponse struct {
	domain.ResponseEnvelope
	Target               string                    `json:"target"`
	Partial              bool                      `json:"partial"`
	ReturnedCapabilities []string                  `json:"returned_capabilities"`
	DeniedCapabilities   []domain.CapabilityDenial `json:"denied_capabilities,omitempty"`
	Pagination           *domain.PaginationMeta    `json:"pagination,omitempty"`
	Results              map[string]any            `json:"results"`
}

type CatalogDatabase struct {
	Schemas map[string]*CatalogSchema `json:"schemas"`
}

type CatalogSchema struct {
	Tables map[string]*CatalogTable `json:"tables"`
}

type CatalogTable struct {
	Type        string        `json:"type,omitempty"`
	Description *string       `json:"description,omitempty"`
	RowCount    *int64        `json:"row_count,omitempty"`
	SizeBytes   *int64        `json:"size_bytes,omitempty"`
	Fields      []FieldDetail `json:"fields,omitempty"`
}

type FieldDetail struct {
	Name             string  `json:"name"`
	Type             string  `json:"type"`
	Description      *string `json:"description,omitempty"`
	IsPK             bool    `json:"is_pk"`
	IsFK             bool    `json:"is_fk"`
	Nullable         bool    `json:"nullable"`
	DefaultValue     *string `json:"default_value,omitempty"`
	ReferencedTable  *string `json:"referenced_table,omitempty"`
	ReferencedColumn *string `json:"referenced_column,omitempty"`
}

func buildCatalog(structures []connectors.Structure, fields []connectors.Field, stats []connectors.Statistic) map[string]*CatalogDatabase {
	catalog := make(map[string]*CatalogDatabase)

	getTableNode := func(db, schema, table string) *CatalogTable {
		dbNode, ok := catalog[db]
		if !ok {
			dbNode = &CatalogDatabase{Schemas: make(map[string]*CatalogSchema)}
			catalog[db] = dbNode
		}
		schemaNode, ok := dbNode.Schemas[schema]
		if !ok {
			schemaNode = &CatalogSchema{Tables: make(map[string]*CatalogTable)}
			dbNode.Schemas[schema] = schemaNode
		}
		tableNode, ok := schemaNode.Tables[table]
		if !ok {
			tableNode = &CatalogTable{}
			schemaNode.Tables[table] = tableNode
		}
		return tableNode
	}

	for _, s := range structures {
		t := getTableNode(s.Database, s.Schema, s.Name)
		t.Type = s.Type
		if s.Description != nil {
			t.Description = s.Description
		}
	}

	for _, f := range fields {
		t := getTableNode(f.Database, f.Schema, f.Table)
		t.Fields = append(t.Fields, FieldDetail{
			Name:             f.Name,
			Type:             f.Type,
			Description:      f.Description,
			IsPK:             f.IsPK,
			IsFK:             f.IsFK,
			Nullable:         f.Nullable,
			DefaultValue:     f.DefaultValue,
			ReferencedTable:  f.ReferencedTable,
			ReferencedColumn: f.ReferencedColumn,
		})
	}

	for _, st := range stats {
		t := getTableNode(st.Database, st.Schema, st.Table)
		rCount := st.RowCount
		sBytes := st.Size
		t.RowCount = &rCount
		t.SizeBytes = &sBytes
	}

	return catalog
}

// QueryHandler handles the main POST /v1/query endpoint
// @Summary      Execute Query
// @Description  Evaluates capabilities and policies, then executes queries to return metadata or structures.
// @Tags         query
// @Accept       json
// @Produce      json
// @Param        query  body      domain.QueryRequest  true  "Query Request"
// @Success      200    {object}  QueryResponse
// @Security     BearerAuth
// @Router       /query [post]
func QueryHandler(engine *policy.Engine, logger *audit.Logger, registry ConnectorRegistry) http.HandlerFunc {
	return QueryHandlerWithOptions(engine, logger, registry, QueryOptions{})
}

// QueryHandlerWithOptions handles POST /v1/query with optional pagination and concurrency limits.
func QueryHandlerWithOptions(engine *policy.Engine, logger *audit.Logger, registry ConnectorRegistry, opts QueryOptions) http.HandlerFunc {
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

		// 1. Evaluate Capabilities & Policies
		partialResp, err := engine.EvaluateCapabilities(req)
		if err != nil {
			// e.g. Target Not Found
			writeError(w, err, http.StatusNotFound)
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
		results := make(map[string]any)
		ctx := r.Context()

		var flatStructures []connectors.Structure
		var flatFields []connectors.Field
		var flatStats []connectors.Statistic

		for _, cap := range partialResp.ReturnedCapabilities {
			switch cap {
			case "metadata":
				meta, err := connector.DiscoverMetadata(ctx)
				if err != nil {
					writeError(w, err, http.StatusInternalServerError)
					return
				}
				results["metadata"] = meta
			case "structures":
				structures, err := connector.DiscoverStructures(ctx, effectiveScope)
				if err != nil {
					writeError(w, err, http.StatusInternalServerError)
					return
				}
				flatStructures = structures
			case "fields":
				fields, err := connector.DiscoverFields(ctx, effectiveScope)
				if err != nil {
					writeError(w, err, http.StatusInternalServerError)
					return
				}
				flatFields = fields
			case "statistics":
				stats, err := connector.DiscoverStatistics(ctx, effectiveScope)
				if err != nil {
					writeError(w, err, http.StatusInternalServerError)
					return
				}
				flatStats = stats
			}
		}

		var pageMeta *domain.PaginationMeta
		if limit, offset, active := resolvePageBounds(req.Limit, req.Offset, opts); active && len(flatStructures) > 0 {
			sort.Slice(flatStructures, func(i, j int) bool {
				if flatStructures[i].Database != flatStructures[j].Database {
					return flatStructures[i].Database < flatStructures[j].Database
				}
				if flatStructures[i].Schema != flatStructures[j].Schema {
					return flatStructures[i].Schema < flatStructures[j].Schema
				}
				return flatStructures[i].Name < flatStructures[j].Name
			})
			sIdx, eIdx, pm := paginateRange(len(flatStructures), limit, offset)
			pageMeta = pm
			flatStructures = flatStructures[sIdx:eIdx]
			allowedKeys := make(map[string]bool, len(flatStructures))
			for _, st := range flatStructures {
				allowedKeys[st.Database+"."+st.Schema+"."+st.Name] = true
			}
			if len(flatFields) > 0 {
				filtered := flatFields[:0]
				for _, f := range flatFields {
					if allowedKeys[f.Database+"."+f.Schema+"."+f.Table] {
						filtered = append(filtered, f)
					}
				}
				flatFields = filtered
			}
			if len(flatStats) > 0 {
				filtered := flatStats[:0]
				for _, st := range flatStats {
					if allowedKeys[st.Database+"."+st.Schema+"."+st.Table] {
						filtered = append(filtered, st)
					}
				}
				flatStats = filtered
			}
		}

		if len(flatStructures) > 0 || len(flatFields) > 0 || len(flatStats) > 0 {
			results["catalog"] = buildCatalog(flatStructures, flatFields, flatStats)
		}

		// 4. Construct Final Response
		finalResp := QueryResponse{
			ResponseEnvelope:     buildEnvelope(r, engine.ProbeID()),
			Target:               partialResp.Target,
			Partial:              partialResp.Partial,
			ReturnedCapabilities: partialResp.ReturnedCapabilities,
			DeniedCapabilities:   partialResp.DeniedCapabilities,
			Pagination:           pageMeta,
			Results:              results,
		}

		respBytes, _ := json.Marshal(finalResp)

		// 5. Audit Logging
		reqID := finalResp.RequestID
		auditRec := audit.Record{
			Timestamp:      time.Now().UTC().Format(time.RFC3339),
			EventID:        "evt-" + time.Now().Format("20060102150405"), // Simplistic ID generator
			RequestID:      reqID,
			ProbeID:        finalResp.ProbeID,
			Endpoint:       "/v1/query",
			Method:         "POST",
			Target:         req.Target,
			RequestedCaps:  req.Resources,
			AllowedCaps:    partialResp.ReturnedCapabilities,
			DeniedCaps:     partialResp.DeniedCapabilities,
			RequestedScope: req.Scope,
			EffectiveScope: effectiveScope,
			FinalState:     "success",
			StatusCode:     200,
			Duration:       time.Since(start).String(),
			ResponseBody:   respBytes,
		}

		if logger != nil {
			if err := logger.Write(auditRec); err != nil {
				// If fail_closed triggers, write returns an error. We must fail the request.
				writeError(w, err, http.StatusInternalServerError)
				return
			}
		}

		// 6. Send Response
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write(respBytes)
	}
}

func writeError(w http.ResponseWriter, err error, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	
	if probeErr, ok := err.(*domain.ProbeError); ok {
		json.NewEncoder(w).Encode(probeErr)
		return
	}
	
	json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}
