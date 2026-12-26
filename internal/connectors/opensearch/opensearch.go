package opensearch

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
)

// Config holds configuration for a read-only OpenSearch / Elasticsearch REST connector.
type Config struct {
	TargetID   string
	BaseURL    string
	Host       string
	Port       int
	Database   string
	User       string
	Password   string `json:"-" yaml:"-"`
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for OpenSearch / Elasticsearch (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only OpenSearch connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: defaultHTTPTimeout},
	}
}

func (c *Connector) resolveBaseURL() (string, error) {
	if strings.TrimSpace(c.cfg.BaseURL) != "" {
		u, err := url.Parse(strings.TrimSpace(c.cfg.BaseURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("opensearch invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("opensearch requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 9200
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "opensearch"
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create opensearch request", nil)
	}
	if c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	} else if c.cfg.Token != "" {
		hdr := strings.TrimSpace(c.cfg.AuthHeader)
		if hdr == "" {
			req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
		} else {
			req.Header.Set(hdr, c.cfg.Token)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach opensearch endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read opensearch response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "opensearch response exceeds maximum allowed size", nil)
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "opensearch authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("opensearch returned HTTP %d", resp.StatusCode), nil)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return domain.NewError(domain.ErrQueryError, "invalid opensearch JSON response", nil)
	}
	return nil
}

// Connect verifies OpenSearch reachability.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks OpenSearch root endpoint.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doGetJSON(ctx, "/", &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

type rootInfo struct {
	Version struct {
		Number string `json:"number"`
	} `json:"version"`
}

// DiscoverMetadata returns OpenSearch version metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var info rootInfo
	if err := c.doGetJSON(ctx, "/", &info); err != nil {
		return nil, err
	}
	ver := info.Version.Number
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "opensearch",
		Version: ver,
	}, nil
}

type catIndex struct {
	Index     string `json:"index"`
	DocsCount string `json:"docs.count"`
	StoreSize string `json:"store.size"`
}

func (c *Connector) listIndices(ctx context.Context) ([]catIndex, error) {
	var raw []catIndex
	if err := c.doGetJSON(ctx, "/_cat/indices?format=json&bytes=b", &raw); err != nil {
		return nil, err
	}
	out := make([]catIndex, 0, len(raw))
	for _, idx := range raw {
		if idx.Index == "" || strings.HasPrefix(idx.Index, ".") {
			continue
		}
		out = append(out, idx)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out, nil
}

// DiscoverStructures returns one Structure (Type: "index") per allowed non-system index.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	indices, err := c.listIndices(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(indices))
	for _, idx := range indices {
		if !filter.AllowsObject(dbName, "indices", idx.Index) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "indices",
			Name:     idx.Index,
			Type:     "index",
		})
	}
	return out, nil
}

// DiscoverFields extracts flattened field mappings from GET /{index}/_mapping.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	indices, err := c.listIndices(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, idx := range indices {
		if !filter.AllowsObject(dbName, "indices", idx.Index) {
			continue
		}
		var mappingResp map[string]struct {
			Mappings struct {
				Properties map[string]mappingProp `json:"properties"`
			} `json:"mappings"`
		}
		if err := c.doGetJSON(ctx, "/"+url.PathEscape(idx.Index)+"/_mapping", &mappingResp); err != nil {
			return nil, err
		}
		idxEntry, ok := mappingResp[idx.Index]
		if !ok {
			continue
		}
		collectMappingFields(dbName, idx.Index, "", idxEntry.Mappings.Properties, &out)
	}
	return out, nil
}

type mappingProp struct {
	Type       string                 `json:"type"`
	Properties map[string]mappingProp `json:"properties"`
}

func collectMappingFields(dbName, indexName, prefix string, props map[string]mappingProp, out *[]connectors.Field) {
	if len(props) == 0 {
		return
	}
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		p := props[k]
		fullName := k
		if prefix != "" {
			fullName = prefix + "." + k
		}
		fieldType := p.Type
		if fieldType == "" && len(p.Properties) > 0 {
			fieldType = "object"
		}
		if fieldType == "" {
			fieldType = "unknown"
		}
		*out = append(*out, connectors.Field{
			Database: dbName,
			Schema:   "indices",
			Table:    indexName,
			Name:     fullName,
			Type:     fieldType,
			Nullable: true,
		})
		if len(p.Properties) > 0 {
			collectMappingFields(dbName, indexName, fullName, p.Properties, out)
		}
	}
}

// DiscoverStatistics returns document counts and byte sizes from /_cat/indices.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	indices, err := c.listIndices(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(indices))
	for _, idx := range indices {
		if !filter.AllowsObject(dbName, "indices", idx.Index) {
			continue
		}
		docsCount, _ := strconv.ParseInt(idx.DocsCount, 10, 64)
		storeSize, _ := strconv.ParseInt(idx.StoreSize, 10, 64)
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   "indices",
			Table:    idx.Index,
			RowCount: docsCount,
			Size:     storeSize,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
