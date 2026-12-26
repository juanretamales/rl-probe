package policy

import (
	"rl-probe/internal/config"
	"rl-probe/internal/domain"
)

// Engine is responsible for enforcing local security policies against incoming requests
type Engine struct {
	config *config.Config
}

// NewEngine creates a new policy engine with the given configuration
func NewEngine(cfg *config.Config) *Engine {
	return &Engine{
		config: cfg,
	}
}

// ProbeID returns the configured probe identifier, if set.
func (e *Engine) ProbeID() string {
	if e == nil || e.config == nil {
		return ""
	}
	return e.config.Probe.ID
}

// EvaluateCapabilities cross-checks the requested resources against the local target capabilities
func (e *Engine) EvaluateCapabilities(req domain.QueryRequest) (*domain.PartialResponse, error) {
	var target *config.TargetConfig
	for _, t := range e.config.Targets {
		if t.ID == req.Target {
			target = &t
			break
		}
	}

	if target == nil {
		return nil, domain.NewError(domain.ErrTargetNotFound, "target not found", nil)
	}

	resp := &domain.PartialResponse{
		Target:               target.ID,
		ReturnedCapabilities: []string{},
		DeniedCapabilities:   []domain.CapabilityDenial{},
	}

	// If no resources are specifically requested, act as "*" (request all available)
	if len(req.Resources) == 0 {
		if target.Capabilities.Metadata { req.Resources = append(req.Resources, "metadata") }
		if target.Capabilities.Structures { req.Resources = append(req.Resources, "structures") }
		if target.Capabilities.Fields { req.Resources = append(req.Resources, "fields") }
		if target.Capabilities.Constraints { req.Resources = append(req.Resources, "constraints") }
		if target.Capabilities.Indexes { req.Resources = append(req.Resources, "indexes") }
		if target.Capabilities.Statistics { req.Resources = append(req.Resources, "statistics") }
		if target.Capabilities.Definitions { req.Resources = append(req.Resources, "definitions") }
		if target.Capabilities.Users { req.Resources = append(req.Resources, "users") }
		if target.Capabilities.Roles { req.Resources = append(req.Resources, "roles") }
		if target.Capabilities.Memberships { req.Resources = append(req.Resources, "memberships") }
		if target.Capabilities.Grants { req.Resources = append(req.Resources, "grants") }
		if target.Capabilities.SampleData { req.Resources = append(req.Resources, "sample_data") }
	}

	for _, resource := range req.Resources {
		allowed := e.isCapabilityAllowed(target.Capabilities, resource)
		if allowed {
			resp.ReturnedCapabilities = append(resp.ReturnedCapabilities, resource)
		} else {
			resp.DeniedCapabilities = append(resp.DeniedCapabilities, domain.CapabilityDenial{
				Capability: resource,
				Reason:     "disabled_by_local_policy",
			})
			resp.Partial = true
		}
	}

	return resp, nil
}

func (e *Engine) isCapabilityAllowed(caps config.CapabilitiesConfig, resource string) bool {
	switch resource {
	case "metadata":
		return caps.Metadata
	case "structures":
		return caps.Structures
	case "fields":
		return caps.Fields
	case "constraints":
		return caps.Constraints
	case "indexes":
		return caps.Indexes
	case "statistics":
		return caps.Statistics
	case "definitions":
		return caps.Definitions
	case "users":
		return caps.Users
	case "roles":
		return caps.Roles
	case "memberships":
		return caps.Memberships
	case "grants":
		return caps.Grants
	case "sample_data":
		return caps.SampleData
	default:
		// Unknown capabilities are always denied
		return false
	}
}

// EvaluateScope returns the effective scope resulting from the intersection
// of the requested scope and the local configured policy.
func (e *Engine) EvaluateScope(req domain.QueryRequest) (map[string]any, error) {
	var target *config.TargetConfig
	for _, t := range e.config.Targets {
		if t.ID == req.Target {
			target = &t
			break
		}
	}

	if target == nil {
		return nil, domain.NewError(domain.ErrTargetNotFound, "target not found", nil)
	}

	effectiveScope := make(map[string]any)
	if req.Scope == nil || len(req.Scope) == 0 {
		// If no scope is requested, default to maximum allowed by policy
		if target.Scope.Mode != "unrestricted" {
			if len(target.Scope.Schemas.Allow) > 0 {
				effectiveScope["schemas"] = target.Scope.Schemas.Allow
			}
			if len(target.Scope.Databases.Allow) > 0 {
				effectiveScope["databases"] = target.Scope.Databases.Allow
			}
		}
		return effectiveScope, nil
	}

	if target.Scope.Mode == "unrestricted" {
		// In unrestricted mode, pass the scope as is
		for k, v := range req.Scope {
			effectiveScope[k] = v
		}
		return effectiveScope, nil
	}

	// Mode is restricted, we must intersect
	// Currently supporting schemas intersection as an example
	if reqSchemas, ok := req.Scope["schemas"].([]any); ok {
		var allowedSchemas []string
		for _, s := range reqSchemas {
			schemaStr, ok := s.(string)
			if !ok {
				continue
			}
			if isAllowed(schemaStr, target.Scope.Schemas.Allow) {
				allowedSchemas = append(allowedSchemas, schemaStr)
			}
		}
		effectiveScope["schemas"] = allowedSchemas
	}

	// Similar logic would apply to databases or other scope dimensions
	if reqDatabases, ok := req.Scope["databases"].([]any); ok {
		var allowedDbs []string
		for _, d := range reqDatabases {
			dbStr, ok := d.(string)
			if !ok {
				continue
			}
			if isAllowed(dbStr, target.Scope.Databases.Allow) {
				allowedDbs = append(allowedDbs, dbStr)
			}
		}
		effectiveScope["databases"] = allowedDbs
	}

	return effectiveScope, nil
}

func isAllowed(item string, allowList []string) bool {
	for _, a := range allowList {
		if a == item {
			return true
		}
	}
	return false
}

// GetVisibleTargets returns the list of targets authorized to be seen by the API,
// mapping them to the safe domain.TargetResponse model.
func (e *Engine) GetVisibleTargets() []domain.TargetResponse {
	var responses []domain.TargetResponse
	for _, t := range e.config.Targets {
		var caps []string
		if t.Capabilities.Metadata { caps = append(caps, "metadata") }
		if t.Capabilities.Structures { caps = append(caps, "structures") }
		if t.Capabilities.Fields { caps = append(caps, "fields") }
		if t.Capabilities.Constraints { caps = append(caps, "constraints") }
		if t.Capabilities.Indexes { caps = append(caps, "indexes") }
		if t.Capabilities.Statistics { caps = append(caps, "statistics") }
		if t.Capabilities.Definitions { caps = append(caps, "definitions") }
		if t.Capabilities.Users { caps = append(caps, "users") }
		if t.Capabilities.Roles { caps = append(caps, "roles") }
		if t.Capabilities.Memberships { caps = append(caps, "memberships") }
		if t.Capabilities.Grants { caps = append(caps, "grants") }
		if t.Capabilities.SampleData { caps = append(caps, "sample_data") }

		responses = append(responses, domain.TargetResponse{
			ID:           t.ID,
			Connector:    t.Connector,
			Capabilities: caps,
			Scope: map[string]any{
				"mode":      t.Scope.Mode,
				"schemas":   t.Scope.Schemas,
				"databases": t.Scope.Databases,
			},
		})
	}
	return responses
}
