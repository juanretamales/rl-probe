package neo4j

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
)

// Config holds configuration for a read-only Neo4j HTTP Cypher API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	User     string
	Password string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Neo4j Graph DB (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Neo4j connector.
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
			return "", fmt.Errorf("neo4j invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("neo4j requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 7474
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "neo4j"
}

type cypherResp struct {
	Results []struct {
		Columns []string `json:"columns"`
		Data    []struct {
			Row []any `json:"row"`
		} `json:"data"`
	} `json:"results"`
	Errors []struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"errors"`
}

func (c *Connector) doCypher(ctx context.Context, dbName, statement string) ([]map[string]any, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	payload, _ := json.Marshal(map[string]any{
		"statements": []map[string]any{
			{"statement": statement},
		},
	})
	endpoint := fmt.Sprintf("%s/db/%s/tx/commit", base, url.PathEscape(dbName))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to create neo4j request", nil)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach neo4j endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read neo4j response", nil)
	}
	if len(body) > maxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "neo4j response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, domain.NewError(domain.ErrCredentialError, "neo4j authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("neo4j returned HTTP %d", resp.StatusCode), nil)
	}

	var parsed cypherResp
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "invalid neo4j JSON response", nil)
	}
	if len(parsed.Errors) > 0 {
		return nil, domain.NewError(domain.ErrQueryError, "neo4j cypher query failed", nil)
	}
	if len(parsed.Results) == 0 {
		return []map[string]any{}, nil
	}
	res := parsed.Results[0]
	out := make([]map[string]any, 0, len(res.Data))
	for _, row := range res.Data {
		m := make(map[string]any, len(res.Columns))
		for i, col := range res.Columns {
			if i < len(row.Row) {
				m[col] = row.Row[i]
			}
		}
		out = append(out, m)
	}
	return out, nil
}

// Connect verifies Neo4j connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping executes a read-only Cypher RETURN 1 check.
func (c *Connector) Ping(ctx context.Context) error {
	_, err := c.doCypher(ctx, c.normalizedDatabase(), "RETURN 1 AS ok")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Neo4j server version from GET /.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/", nil)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to create neo4j metadata request", nil)
	}
	if c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach neo4j endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read neo4j metadata", nil)
	}
	var banner struct {
		Neo4jVersion string `json:"neo4j_version"`
	}
	_ = json.Unmarshal(body, &banner)
	ver := banner.Neo4jVersion
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "neo4j",
		Version: ver,
	}, nil
}

// DiscoverStructures returns node labels and relationship types within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	labels, err := c.doCypher(ctx, dbName, "CALL db.labels() YIELD label RETURN label ORDER BY label")
	if err != nil {
		return nil, err
	}
	rels, err := c.doCypher(ctx, dbName, "CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType ORDER BY relationshipType")
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(labels)+len(rels))
	for _, r := range labels {
		lbl, _ := r["label"].(string)
		if lbl == "" || !filter.AllowsObject(dbName, "labels", lbl) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "labels",
			Name:     lbl,
			Type:     "node_label",
		})
	}
	for _, r := range rels {
		rt, _ := r["relationshipType"].(string)
		if rt == "" || !filter.AllowsObject(dbName, "relationships", rt) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "relationships",
			Name:     rt,
			Type:     "relationship_type",
		})
	}
	return out, nil
}

// DiscoverFields returns property schemas for node labels within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	rows, err := c.doCypher(ctx, dbName, "CALL db.schema.nodeTypeProperties() YIELD nodeLabels, propertyName, propertyTypes, mandatory RETURN nodeLabels, propertyName, propertyTypes, mandatory")
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, r := range rows {
		propName, _ := r["propertyName"].(string)
		if propName == "" {
			continue
		}
		labelsAny, _ := r["nodeLabels"].([]any)
		mandatory, _ := r["mandatory"].(bool)

		propType := "any"
		if pts, ok := r["propertyTypes"].([]any); ok && len(pts) > 0 {
			strs := make([]string, 0, len(pts))
			for _, pt := range pts {
				if s, ok := pt.(string); ok && s != "" {
					strs = append(strs, s)
				}
			}
			if len(strs) > 0 {
				propType = strings.Join(strs, "|")
			}
		}

		for _, lAny := range labelsAny {
			lbl, _ := lAny.(string)
			if lbl == "" || !filter.AllowsObject(dbName, "labels", lbl) {
				continue
			}
			out = append(out, connectors.Field{
				Database: dbName,
				Schema:   "labels",
				Table:    lbl,
				Name:     propName,
				Type:     propType,
				Nullable: !mandatory,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Table != out[j].Table {
			return out[i].Table < out[j].Table
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// DiscoverStatistics returns node counts per label within effectiveScope.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	rows, err := c.doCypher(ctx, dbName, "MATCH (n) WITH labels(n) AS lbls UNWIND lbls AS label RETURN label, count(*) AS cnt ORDER BY label")
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(rows))
	for _, r := range rows {
		lbl, _ := r["label"].(string)
		if lbl == "" || !filter.AllowsObject(dbName, "labels", lbl) {
			continue
		}
		var cnt int64
		if f, ok := r["cnt"].(float64); ok {
			cnt = int64(f)
		}
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   "labels",
			Table:    lbl,
			RowCount: cnt,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
