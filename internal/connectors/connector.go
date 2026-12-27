package connectors

import (
	"context"
	"time"
)

// Metadata represents basic server metadata
type Metadata struct {
	Version string `json:"version"`
	Name    string `json:"name"`
}

// Structure represents a table, view, etc.
type Structure struct {
	Database    string  `json:"database"`
	Schema      string  `json:"schema"`
	Name        string  `json:"name"`
	Type        string  `json:"type"` // e.g., "table", "view"
	Description *string `json:"description,omitempty"`
}

// Field represents a column in a structure
type Field struct {
	Database         string  `json:"database"`
	Schema           string  `json:"schema"`
	Table            string  `json:"table"`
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

// Statistic represents row count and size for a table
type Statistic struct {
	Database string `json:"database"`
	Schema   string `json:"schema"`
	Table    string `json:"table"`
	RowCount int64  `json:"row_count"`
	Size     int64  `json:"size_bytes"`
}

// User represents a database user and their privileges
type User struct {
	Username        string     `json:"username"`
	Description     *string    `json:"description,omitempty"`
	IsExpired       bool       `json:"is_expired"`
	IsLocked        bool       `json:"is_locked"`
	HasPassword     bool       `json:"has_password"`
	Inherits        bool       `json:"inherits"`
	ConnectionLimit int        `json:"connection_limit"`
	ExpirationDate  *time.Time `json:"expiration_date,omitempty"`
	CreationDate    *time.Time `json:"creation_date,omitempty"`
	Permissions     []string   `json:"permissions"`
	Roles           []string   `json:"roles,omitempty"`
	Memberships     []string   `json:"memberships,omitempty"`
	Grants          []string   `json:"grants,omitempty"`
}

// Connector defines the standard contract for any database engine
type Connector interface {
	// Connect establishes the connection using the configured credentials
	Connect(ctx context.Context) error
	
	// Ping verifies the connection is alive
	Ping(ctx context.Context) error
	
	// Close terminates the connection
	Close() error
	
	// DiscoverMetadata returns basic engine metadata
	DiscoverMetadata(ctx context.Context) (*Metadata, error)
	
	// DiscoverStructures returns tables and views within the allowed scope
	// effectiveScope is the intersection of requested scope and local policy
	DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]Structure, error)
	
	// DiscoverFields returns columns within the allowed scope
	DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]Field, error)
	
	// DiscoverStatistics returns row counts and sizes for tables
	DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]Statistic, error)
	
	// DiscoverUsers returns users and their general permissions
	DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]User, error)
	
	// TODO: Add DiscoverConstraints, etc. for future iterations
}