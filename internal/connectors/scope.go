package connectors

import "slices"

// ExtractScopeSlice extracts a string slice from effectiveScope[key].
// It returns (values, true) when the key is present (including an empty slice,
// which represents an empty policy intersection), and (nil, false) when absent.
func ExtractScopeSlice(scope map[string]any, key string) ([]string, bool) {
	if scope == nil {
		return nil, false
	}
	val, ok := scope[key]
	if !ok || val == nil {
		return nil, false
	}
	switch v := val.(type) {
	case []string:
		out := make([]string, 0, len(v))
		for _, s := range v {
			if s != "" {
				out = append(out, s)
			}
		}
		return out, true
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out, true
	default:
		return nil, false
	}
}

// ScopeFilter holds normalized allow-lists extracted from effectiveScope.
// A Has* flag distinguishes an absent key (no restriction on that dimension)
// from an explicitly empty slice (empty intersection -> deny all).
type ScopeFilter struct {
	Databases    []string
	HasDatabases bool
	Schemas      []string
	HasSchemas   bool
	Tables       []string
	HasTables    bool
	Users        []string
	HasUsers     bool
}

// ParseScopeFilter parses effectiveScope into a normalized ScopeFilter.
func ParseScopeFilter(effectiveScope map[string]any) ScopeFilter {
	dbs, hasDbs := ExtractScopeSlice(effectiveScope, "databases")
	schemas, hasSchemas := ExtractScopeSlice(effectiveScope, "schemas")
	tables, hasTables := ExtractScopeSlice(effectiveScope, "tables")
	users, hasUsers := ExtractScopeSlice(effectiveScope, "users")
	return ScopeFilter{
		Databases:    dbs,
		HasDatabases: hasDbs,
		Schemas:      schemas,
		HasSchemas:   hasSchemas,
		Tables:       tables,
		HasTables:    hasTables,
		Users:        users,
		HasUsers:     hasUsers,
	}
}

// IsEmptyObjectScope reports whether any object-level scope dimension
// (databases, schemas, tables) was explicitly provided as an empty list.
func (f ScopeFilter) IsEmptyObjectScope() bool {
	return (f.HasDatabases && len(f.Databases) == 0) ||
		(f.HasSchemas && len(f.Schemas) == 0) ||
		(f.HasTables && len(f.Tables) == 0)
}

// AllowsDatabase checks whether a database is permitted by the database scope filter.
func (f ScopeFilter) AllowsDatabase(database string) bool {
	if f.HasDatabases {
		return slices.Contains(f.Databases, database)
	}
	return true
}

// AllowsObject checks whether a database/schema/table tuple is permitted by the filter.
func (f ScopeFilter) AllowsObject(database, schema, table string) bool {
	if f.HasDatabases && !slices.Contains(f.Databases, database) {
		return false
	}
	if f.HasSchemas && !slices.Contains(f.Schemas, schema) {
		return false
	}
	if f.HasTables && !slices.Contains(f.Tables, table) {
		return false
	}
	return true
}

// AllowsUser checks whether a username is permitted by the user scope filter.
func (f ScopeFilter) AllowsUser(username string) bool {
	if f.HasUsers {
		return slices.Contains(f.Users, username)
	}
	return true
}
