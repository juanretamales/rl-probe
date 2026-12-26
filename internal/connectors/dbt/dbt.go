package dbt

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const maxArtifactBytes = 32 * 1024 * 1024 // 32 MiB safety cap

// Config holds configuration for a read-only dbt Core artifact connector.
type Config struct {
	TargetID     string
	ManifestPath string
	CatalogPath  string
	Database     string
}

// Connector implements connectors.Connector for dbt Core (manifest.json + optional catalog.json).
type Connector struct {
	cfg      Config
	mu       sync.RWMutex
	manifest *manifestDoc
	catalog  *catalogDoc
}

// NewConnector creates a new read-only dbt Core connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg}
}

type manifestDoc struct {
	Metadata struct {
		DbtVersion  string `json:"dbt_version"`
		ProjectName string `json:"project_name"`
	} `json:"metadata"`
	Nodes   map[string]manifestNode `json:"nodes"`
	Sources map[string]manifestNode `json:"sources"`
}

type manifestNode struct {
	ResourceType string                    `json:"resource_type"`
	Database     string                    `json:"database"`
	Schema       string                    `json:"schema"`
	Name         string                    `json:"name"`
	Alias        string                    `json:"alias"`
	Identifier   string                    `json:"identifier"`
	Description  string                    `json:"description"`
	Columns      map[string]manifestColumn `json:"columns"`
}

type manifestColumn struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	DataType    string `json:"data_type"`
}

type catalogDoc struct {
	Nodes   map[string]catalogNode `json:"nodes"`
	Sources map[string]catalogNode `json:"sources"`
}

type catalogNode struct {
	Columns map[string]catalogColumn `json:"columns"`
	Stats   map[string]catalogStat   `json:"stats"`
}

type catalogColumn struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Index   int    `json:"index"`
	Comment string `json:"comment"`
}

type catalogStat struct {
	ID      string  `json:"id"`
	Value   float64 `json:"value"`
	Include bool    `json:"include"`
}

func (c *Connector) resolvePaths() (string, string, error) {
	p := strings.TrimSpace(c.cfg.ManifestPath)
	if p == "" {
		return "", "", fmt.Errorf("dbt requires spec_file pointing to manifest.json or target directory")
	}
	info, err := os.Stat(p)
	if err == nil && info.IsDir() {
		manifestPath := filepath.Join(p, "manifest.json")
		catalogPath := strings.TrimSpace(c.cfg.CatalogPath)
		if catalogPath == "" {
			catalogPath = filepath.Join(p, "catalog.json")
		}
		return manifestPath, catalogPath, nil
	}
	catalogPath := strings.TrimSpace(c.cfg.CatalogPath)
	if catalogPath == "" {
		catalogPath = filepath.Join(filepath.Dir(p), "catalog.json")
	}
	return p, catalogPath, nil
}

func readJSONFile(path string, dst any) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Size() > maxArtifactBytes {
		return fmt.Errorf("artifact %s exceeds maximum allowed size", filepath.Base(path))
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dst)
}

func (c *Connector) load() (*manifestDoc, *catalogDoc, error) {
	manifestPath, catalogPath, err := c.resolvePaths()
	if err != nil {
		return nil, nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}

	var m manifestDoc
	if err := readJSONFile(manifestPath, &m); err != nil {
		if os.IsNotExist(err) {
			return nil, nil, domain.NewError(domain.ErrConnectivityError, "dbt manifest.json not found", nil)
		}
		return nil, nil, domain.NewError(domain.ErrQueryError, "failed to parse dbt manifest.json", err)
	}

	var cat *catalogDoc
	if catalogPath != "" {
		var parsed catalogDoc
		if err := readJSONFile(catalogPath, &parsed); err == nil {
			cat = &parsed
		}
	}

	c.mu.Lock()
	c.manifest = &m
	c.catalog = cat
	c.mu.Unlock()
	return &m, cat, nil
}

func (c *Connector) ensureLoaded() (*manifestDoc, *catalogDoc, error) {
	c.mu.RLock()
	m, cat := c.manifest, c.catalog
	c.mu.RUnlock()
	if m != nil {
		return m, cat, nil
	}
	return c.load()
}

// Connect loads and validates dbt artifacts.
func (c *Connector) Connect(ctx context.Context) error {
	_, _, err := c.load()
	return err
}

// Ping verifies that manifest.json is readable and valid.
func (c *Connector) Ping(ctx context.Context) error {
	_, _, err := c.load()
	return err
}

// Close clears cached dbt artifacts.
func (c *Connector) Close() error {
	c.mu.Lock()
	c.manifest = nil
	c.catalog = nil
	c.mu.Unlock()
	return nil
}

// DiscoverMetadata returns dbt Core version metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	m, _, err := c.ensureLoaded()
	if err != nil {
		return nil, err
	}
	ver := m.Metadata.DbtVersion
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "dbt",
		Version: ver,
	}, nil
}

type resolvedEntry struct {
	key  string
	node manifestNode
	cat  *catalogNode
}

func (c *Connector) collectEntries(m *manifestDoc, cat *catalogDoc) []resolvedEntry {
	var keys []string
	for k, n := range m.Nodes {
		switch n.ResourceType {
		case "model", "seed", "snapshot":
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	var srcKeys []string
	for k := range m.Sources {
		srcKeys = append(srcKeys, k)
	}
	sort.Strings(srcKeys)

	entries := make([]resolvedEntry, 0, len(keys)+len(srcKeys))
	for _, k := range keys {
		var cn *catalogNode
		if cat != nil {
			if found, ok := cat.Nodes[k]; ok {
				copyNode := found
				cn = &copyNode
			}
		}
		entries = append(entries, resolvedEntry{key: k, node: m.Nodes[k], cat: cn})
	}
	for _, k := range srcKeys {
		var cn *catalogNode
		if cat != nil {
			if found, ok := cat.Sources[k]; ok {
				copyNode := found
				cn = &copyNode
			}
		}
		entries = append(entries, resolvedEntry{key: k, node: m.Sources[k], cat: cn})
	}
	return entries
}

func (c *Connector) entryNames(n manifestNode) (dbName, schemaName, tableName string) {
	dbName = strings.TrimSpace(n.Database)
	if dbName == "" {
		dbName = strings.TrimSpace(c.cfg.Database)
	}
	if dbName == "" {
		dbName = "dbt"
	}
	schemaName = strings.TrimSpace(n.Schema)
	if schemaName == "" {
		schemaName = "public"
	}
	tableName = strings.TrimSpace(n.Alias)
	if tableName == "" {
		tableName = strings.TrimSpace(n.Identifier)
	}
	if tableName == "" {
		tableName = strings.TrimSpace(n.Name)
	}
	return dbName, schemaName, tableName
}

// DiscoverStructures returns models, seeds, snapshots, and sources within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	m, cat, err := c.ensureLoaded()
	if err != nil {
		return nil, err
	}

	entries := c.collectEntries(m, cat)
	out := make([]connectors.Structure, 0, len(entries))
	for _, e := range entries {
		dbName, schemaName, tableName := c.entryNames(e.node)
		if !filter.AllowsObject(dbName, schemaName, tableName) {
			continue
		}
		var desc *string
		if d := strings.TrimSpace(e.node.Description); d != "" {
			desc = &d
		}
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      schemaName,
			Name:        tableName,
			Type:        e.node.ResourceType,
			Description: desc,
		})
	}
	return out, nil
}

// DiscoverFields merges column metadata from manifest.json and catalog.json.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	m, cat, err := c.ensureLoaded()
	if err != nil {
		return nil, err
	}

	entries := c.collectEntries(m, cat)
	out := make([]connectors.Field, 0)
	for _, e := range entries {
		dbName, schemaName, tableName := c.entryNames(e.node)
		if !filter.AllowsObject(dbName, schemaName, tableName) {
			continue
		}

		merged := make(map[string]connectors.Field)
		for colKey, mc := range e.node.Columns {
			colName := mc.Name
			if colName == "" {
				colName = colKey
			}
			colType := mc.DataType
			if colType == "" {
				colType = "unknown"
			}
			var desc *string
			if d := strings.TrimSpace(mc.Description); d != "" {
				desc = &d
			}
			merged[strings.ToLower(colName)] = connectors.Field{
				Database:    dbName,
				Schema:      schemaName,
				Table:       tableName,
				Name:        colName,
				Type:        colType,
				Description: desc,
				Nullable:    true,
			}
		}

		if e.cat != nil {
			for colKey, cc := range e.cat.Columns {
				colName := cc.Name
				if colName == "" {
					colName = colKey
				}
				k := strings.ToLower(colName)
				existing, exists := merged[k]
				if !exists {
					existing = connectors.Field{
						Database: dbName,
						Schema:   schemaName,
						Table:    tableName,
						Name:     colName,
						Nullable: true,
					}
				}
				if cc.Type != "" {
					existing.Type = cc.Type
				}
				if existing.Description == nil && strings.TrimSpace(cc.Comment) != "" {
					cm := strings.TrimSpace(cc.Comment)
					existing.Description = &cm
				}
				merged[k] = existing
			}
		}

		colKeys := make([]string, 0, len(merged))
		for k := range merged {
			colKeys = append(colKeys, k)
		}
		sort.Strings(colKeys)
		for _, k := range colKeys {
			out = append(out, merged[k])
		}
	}
	return out, nil
}

// DiscoverStatistics returns row_count and byte size from catalog.json when available.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	m, cat, err := c.ensureLoaded()
	if err != nil {
		return nil, err
	}
	if cat == nil {
		return []connectors.Statistic{}, nil
	}

	entries := c.collectEntries(m, cat)
	out := make([]connectors.Statistic, 0)
	for _, e := range entries {
		if e.cat == nil {
			continue
		}
		dbName, schemaName, tableName := c.entryNames(e.node)
		if !filter.AllowsObject(dbName, schemaName, tableName) {
			continue
		}

		var rowCount int64
		var sizeBytes int64
		if rc, ok := e.cat.Stats["row_count"]; ok && rc.Include {
			rowCount = int64(rc.Value)
		} else if nr, ok := e.cat.Stats["num_rows"]; ok && nr.Include {
			rowCount = int64(nr.Value)
		}
		if b, ok := e.cat.Stats["bytes"]; ok && b.Include {
			sizeBytes = int64(b.Value)
		}

		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   schemaName,
			Table:    tableName,
			RowCount: rowCount,
			Size:     sizeBytes,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (dbt artifacts do not manage database users).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
