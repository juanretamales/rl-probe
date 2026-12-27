package domain

// ResponseEnvelope holds canonical protocol metadata required by PLANNING.md §16.
type ResponseEnvelope struct {
	APIVersion   string `json:"api_version"`
	ProbeVersion string `json:"probe_version"`
	RequestID    string `json:"request_id"`
	ProbeID      string `json:"probe_id"`
}

// TargetResponse represents the information of a target returned in GET /v1/targets
type TargetResponse struct {
	ID           string   `json:"id"`
	Connector    string         `json:"connector"`
	Capabilities []string       `json:"capabilities"`
	Scope        map[string]any `json:"scope,omitempty"`
}

// CapabilityDenial represents a denied capability and the reason for denial
type CapabilityDenial struct {
	Capability string `json:"capability"`
	Reason     string `json:"reason"`
}

type AuditMetrics struct {
	TotalEvents      int            `json:"total_events"`
	EventsBySourceIP map[string]int `json:"events_by_source_ip"`
	EventsByEndpoint map[string]int `json:"events_by_endpoint"`
}

type AuditRecordDTO struct {
	EventID    string         `json:"event_id"`
	Timestamp  string         `json:"timestamp"`
	SourceIP   string         `json:"source_ip"`
	Endpoint   string         `json:"endpoint"`
	Parameters map[string]any `json:"parameters"`
	KeyID      string         `json:"key_id,omitempty"`
	Signature  string         `json:"signature"`
}

type AuditLogResponse struct {
	ResponseEnvelope
	Date    string           `json:"date"`
	Metrics AuditMetrics     `json:"metrics"`
	Records []AuditRecordDTO `json:"records"`
}

// QueryRequest represents the declarative query sent by RL Catalog
type QueryRequest struct {
	Target    string         `json:"target"`
	Resources []string       `json:"resources"`
	Scope     map[string]any `json:"scope,omitempty"`
	Limit     int            `json:"limit,omitempty"`
	Offset    int            `json:"offset,omitempty"`
}

// PaginationMeta describes deterministic slice pagination metadata.
type PaginationMeta struct {
	Total   int  `json:"total"`
	Limit   int  `json:"limit"`
	Offset  int  `json:"offset"`
	HasMore bool `json:"has_more"`
}

// PartialResponse indicates what was returned and what was denied (as per PLANNING.md 8.2)
type PartialResponse struct {
	Target               string             `json:"target"`
	Partial              bool               `json:"partial"`
	ReturnedCapabilities []string           `json:"returned_capabilities"`
	DeniedCapabilities   []CapabilityDenial `json:"denied_capabilities,omitempty"`
}

// UsersResponse is the final unified response to RL Catalog for the users endpoint
type UsersResponse struct {
	ResponseEnvelope
	Target               string             `json:"target"`
	Partial              bool               `json:"partial"`
	ReturnedCapabilities []string           `json:"returned_capabilities"`
	DeniedCapabilities   []CapabilityDenial `json:"denied_capabilities,omitempty"`
	Pagination           *PaginationMeta    `json:"pagination,omitempty"`
	Users                any                `json:"users"`
}
