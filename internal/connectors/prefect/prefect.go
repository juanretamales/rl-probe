package prefect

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

// Config holds configuration for a read-only Prefect Server / Cloud REST API connector.
type Config struct {
	TargetID   string
	BaseURL    string
	Host       string
	Port       int
	Database   string
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Prefect (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Prefect connector.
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
			return "", fmt.Errorf("prefect invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("prefect requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 4200
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "prefect"
}

func (c *Connector) doJSON(ctx context.Context, method, path string, reqBody any, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}

	var bodyReader io.Reader
	if reqBody != nil {
		rawReq, err := json.Marshal(reqBody)
		if err != nil {
			return domain.NewError(domain.ErrQueryError, "failed to encode prefect request", nil)
		}
		bodyReader = bytes.NewReader(rawReq)
	}

	req, err := http.NewRequestWithContext(ctx, method, base+path, bodyReader)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create prefect request", nil)
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.cfg.Token != "" {
		hdr := strings.TrimSpace(c.cfg.AuthHeader)
		if hdr == "" {
			req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
		} else {
			req.Header.Set(hdr, c.cfg.Token)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach prefect endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read prefect response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "prefect response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "prefect authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("prefect returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid prefect JSON response", nil)
		}
	}
	return nil
}

// Connect verifies Prefect API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks Prefect /api/health.
func (c *Connector) Ping(ctx context.Context) error {
	var ok bool
	return c.doJSON(ctx, http.MethodGet, "/api/health", nil, &ok)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Prefect Server/API version from /api/version.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var ver string
	if err := c.doJSON(ctx, http.MethodGet, "/api/version", nil, &ver); err != nil {
		return nil, err
	}
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "prefect",
		Version: ver,
	}, nil
}

type flowItem struct {
	ID   string   `json:"id"`
	Name string   `json:"name"`
	Tags []string `json:"tags"`
}

type deploymentItem struct {
	ID                    string `json:"id"`
	Name                  string `json:"name"`
	FlowID                string `json:"flow_id"`
	Description           string `json:"description"`
	ParameterOpenAPISchema struct {
		Properties map[string]struct {
			Type        string `json:"type"`
			Description string `json:"description"`
			Default     any    `json:"default"`
		} `json:"properties"`
		Required []string `json:"required"`
	} `json:"parameter_openapi_schema"`
}

// DiscoverStructures returns Prefect flows and deployments within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	var flows []flowItem
	if err := c.doJSON(ctx, http.MethodPost, "/api/flows/filter", map[string]any{"limit": 200}, &flows); err != nil {
		return nil, err
	}
	var deployments []deploymentItem
	if err := c.doJSON(ctx, http.MethodPost, "/api/deployments/filter", map[string]any{"limit": 200}, &deployments); err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(flows)+len(deployments))
	for _, fl := range flows {
		if fl.Name == "" || !filter.AllowsObject(dbName, "flows", fl.Name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "flows",
			Name:     fl.Name,
			Type:     "flow",
		})
	}
	for _, dep := range deployments {
		if dep.Name == "" || !filter.AllowsObject(dbName, "deployments", dep.Name) {
			continue
		}
		var desc *string
		if s := strings.TrimSpace(dep.Description); s != "" {
			desc = &s
		}
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      "deployments",
			Name:        dep.Name,
			Type:        "deployment",
			Description: desc,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Schema != out[j].Schema {
			return out[i].Schema < out[j].Schema
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// DiscoverFields extracts parameter schemas from Prefect deployments within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	var deployments []deploymentItem
	if err := c.doJSON(ctx, http.MethodPost, "/api/deployments/filter", map[string]any{"limit": 200}, &deployments); err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, dep := range deployments {
		if dep.Name == "" || !filter.AllowsObject(dbName, "deployments", dep.Name) {
			continue
		}
		reqSet := make(map[string]bool, len(dep.ParameterOpenAPISchema.Required))
		for _, r := range dep.ParameterOpenAPISchema.Required {
			reqSet[r] = true
		}
		keys := make([]string, 0, len(dep.ParameterOpenAPISchema.Properties))
		for k := range dep.ParameterOpenAPISchema.Properties {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			prop := dep.ParameterOpenAPISchema.Properties[k]
			typ := prop.Type
			if typ == "" {
				typ = "any"
			}
			var desc *string
			if s := strings.TrimSpace(prop.Description); s != "" {
				desc = &s
			}
			var defPtr *string
			if prop.Default != nil {
				d := fmt.Sprintf("%v", prop.Default)
				defPtr = &d
			}
			out = append(out, connectors.Field{
				Database:     dbName,
				Schema:       "deployments",
				Table:        dep.Name,
				Name:         k,
				Type:         typ,
				Description:  desc,
				Nullable:     !reqSet[k],
				DefaultValue: defPtr,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns flow run counts per allowed Prefect flow.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	var flows []flowItem
	if err := c.doJSON(ctx, http.MethodPost, "/api/flows/filter", map[string]any{"limit": 200}, &flows); err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(flows))
	for _, fl := range flows {
		if fl.Name == "" || !filter.AllowsObject(dbName, "flows", fl.Name) {
			continue
		}
		var count int64
		_ = c.doJSON(ctx, http.MethodPost, "/api/flow_runs/count", map[string]any{
			"flows": map[string]any{"id": map[string]any{"any_": []string{fl.ID}}},
		}, &count)
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   "flows",
			Table:    fl.Name,
			RowCount: count,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
