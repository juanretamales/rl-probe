package mlflow

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB safety cap
	defaultPageSize    = 200
	maxPages           = 100
)

// Config holds configuration for a read-only MLflow Tracking/Registry connector.
// Token must never be serialized or logged.
type Config struct {
	TargetID   string
	BaseURL    string
	Host       string
	Port       int
	Database   string
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for MLflow Model Registry (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client

	mu       sync.RWMutex
	versions []discoveredVersion
	loaded   bool
}

type discoveredVersion struct {
	Schema       string
	Name         string
	Description  *string
	Version      string
	CurrentStage string
	Source       string
	RunID        string
	Status       string
	TagsJSON     string
}

// NewConnector creates a new read-only MLflow connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
	}
}

// Connect fetches and caches registered models and model versions in read-only mode.
func (c *Connector) Connect(ctx context.Context) error {
	versions, err := c.fetchAll(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.versions = versions
	c.loaded = true
	c.mu.Unlock()
	return nil
}

// Ping verifies that the MLflow Registry REST API is reachable.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	endpoint := base + "/api/2.0/mlflow/registered-models/search?max_results=1"
	_, err = c.doGet(ctx, endpoint)
	return err
}

// Close clears cached state and closes idle HTTP connections.
func (c *Connector) Close() error {
	c.mu.Lock()
	c.versions = nil
	c.loaded = false
	c.mu.Unlock()
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns basic MLflow connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if _, err := c.ensureLoaded(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "mlflow",
		Version: "2.0",
	}, nil
}

// DiscoverStructures returns one Structure (Type: "model_version") per MLflow model version.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	dbName := c.normalizedDatabaseName()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	versions, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}

	structures := make([]connectors.Structure, 0, len(versions))
	for _, v := range versions {
		if !filter.AllowsObject(dbName, v.Schema, v.Name) {
			continue
		}
		structures = append(structures, connectors.Structure{
			Database:    dbName,
			Schema:      v.Schema,
			Name:        v.Name,
			Type:        "model_version",
			Description: v.Description,
		})
	}
	return structures, nil
}

// DiscoverFields returns version, stage, source, run_id, status, and tags as canonical Fields.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	dbName := c.normalizedDatabaseName()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	versions, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}

	var fields []connectors.Field
	for _, v := range versions {
		if !filter.AllowsObject(dbName, v.Schema, v.Name) {
			continue
		}
		fields = append(fields,
			buildAttrField(dbName, v.Schema, v.Name, "version", "string", v.Version, "Model version number", true),
			buildAttrField(dbName, v.Schema, v.Name, "current_stage", "string", v.CurrentStage, "Registry lifecycle stage", false),
			buildAttrField(dbName, v.Schema, v.Name, "source", "string", v.Source, "Artifact storage URI", false),
			buildAttrField(dbName, v.Schema, v.Name, "run_id", "string", v.RunID, "Originating MLflow run ID", false),
			buildAttrField(dbName, v.Schema, v.Name, "status", "string", v.Status, "Registration status", false),
			buildAttrField(dbName, v.Schema, v.Name, "tags", "json", v.TagsJSON, "Merged registered model and version tags", false),
		)
	}
	return fields, nil
}

// DiscoverStatistics returns an empty slice for MLflow (Read-Only metadata).
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	return []connectors.Statistic{}, nil
}

// DiscoverUsers returns an empty slice for MLflow (Read-Only metadata).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

func buildAttrField(db, schema, table, name, typ, val, desc string, isPK bool) connectors.Field {
	var defVal *string
	nullable := true
	if val != "" {
		v := val
		defVal = &v
		nullable = false
	}
	d := desc
	return connectors.Field{
		Database:     db,
		Schema:       schema,
		Table:        table,
		Name:         name,
		Type:         typ,
		Description:  &d,
		IsPK:         isPK,
		Nullable:     nullable,
		DefaultValue: defVal,
	}
}

func (c *Connector) ensureLoaded(ctx context.Context) ([]discoveredVersion, error) {
	c.mu.RLock()
	if c.loaded {
		versions := c.versions
		c.mu.RUnlock()
		return versions, nil
	}
	c.mu.RUnlock()

	if err := c.Connect(ctx); err != nil {
		return nil, err
	}
	c.mu.RLock()
	versions := c.versions
	c.mu.RUnlock()
	return versions, nil
}

func (c *Connector) normalizedDatabaseName() string {
	if c.cfg.Database != "" {
		return c.cfg.Database
	}
	return "mlflow"
}

func (c *Connector) resolveBaseURL() (string, error) {
	var base string
	if c.cfg.BaseURL != "" {
		base = strings.TrimSpace(c.cfg.BaseURL)
	} else if c.cfg.Host != "" {
		host := strings.TrimSpace(c.cfg.Host)
		if strings.HasPrefix(host, "http://") || strings.HasPrefix(host, "https://") {
			base = host
		} else {
			scheme := "http://"
			if c.cfg.Port == 443 {
				scheme = "https://"
			}
			if c.cfg.Port > 0 && !strings.Contains(host, ":") {
				base = fmt.Sprintf("%s%s:%d", scheme, host, c.cfg.Port)
			} else {
				base = scheme + host
			}
		}
	} else {
		return "", fmt.Errorf("mlflow connector requires spec_url or host")
	}
	return strings.TrimRight(base, "/"), nil
}

func (c *Connector) doGet(ctx context.Context, endpoint string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, "invalid mlflow URL", err)
	}
	req.Header.Set("Accept", "application/json")

	if c.cfg.Token != "" {
		headerName := c.cfg.AuthHeader
		if headerName == "" {
			headerName = "Authorization"
			if !strings.HasPrefix(c.cfg.Token, "Bearer ") && !strings.HasPrefix(c.cfg.Token, "Basic ") {
				req.Header.Set(headerName, "Bearer "+c.cfg.Token)
			} else {
				req.Header.Set(headerName, c.cfg.Token)
			}
		} else {
			req.Header.Set(headerName, c.cfg.Token)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach mlflow API", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrConnectivityError, fmt.Sprintf("mlflow API returned HTTP %d", resp.StatusCode), nil)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to read mlflow API response", err)
	}
	if len(body) > maxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "mlflow API response exceeds maximum allowed size", nil)
	}
	return body, nil
}

type mlflowTag struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type registeredModelsSearchResp struct {
	RegisteredModels []struct {
		Name        string      `json:"name"`
		Description string      `json:"description"`
		Tags        []mlflowTag `json:"tags"`
	} `json:"registered_models"`
	NextPageToken string `json:"next_page_token"`
}

type modelVersionsSearchResp struct {
	ModelVersions []struct {
		Name         string      `json:"name"`
		Version      string      `json:"version"`
		CurrentStage string      `json:"current_stage"`
		Description  string      `json:"description"`
		Source       string      `json:"source"`
		RunID        string      `json:"run_id"`
		Status       string      `json:"status"`
		Tags         []mlflowTag `json:"tags"`
	} `json:"model_versions"`
	NextPageToken string `json:"next_page_token"`
}

type registeredModelInfo struct {
	Description string
	Tags        map[string]string
}

func (c *Connector) fetchAll(ctx context.Context) ([]discoveredVersion, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}

	regModels := make(map[string]registeredModelInfo)
	pageToken := ""
	for page := 0; page < maxPages; page++ {
		q := url.Values{}
		q.Set("max_results", fmt.Sprintf("%d", defaultPageSize))
		if pageToken != "" {
			q.Set("page_token", pageToken)
		}
		endpoint := base + "/api/2.0/mlflow/registered-models/search?" + q.Encode()
		body, err := c.doGet(ctx, endpoint)
		if err != nil {
			return nil, err
		}
		var resp registeredModelsSearchResp
		if err := json.Unmarshal(body, &resp); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to parse mlflow registered-models response", err)
		}
		for _, rm := range resp.RegisteredModels {
			tags := make(map[string]string, len(rm.Tags))
			for _, t := range rm.Tags {
				if t.Key != "" {
					tags[t.Key] = t.Value
				}
			}
			regModels[rm.Name] = registeredModelInfo{
				Description: rm.Description,
				Tags:        tags,
			}
		}
		if resp.NextPageToken == "" {
			break
		}
		pageToken = resp.NextPageToken
	}

	var versions []discoveredVersion
	pageToken = ""
	for page := 0; page < maxPages; page++ {
		q := url.Values{}
		q.Set("max_results", fmt.Sprintf("%d", defaultPageSize))
		if pageToken != "" {
			q.Set("page_token", pageToken)
		}
		endpoint := base + "/api/2.0/mlflow/model-versions/search?" + q.Encode()
		body, err := c.doGet(ctx, endpoint)
		if err != nil {
			return nil, err
		}
		var resp modelVersionsSearchResp
		if err := json.Unmarshal(body, &resp); err != nil {
			return nil, domain.NewError(domain.ErrQueryError, "failed to parse mlflow model-versions response", err)
		}
		for _, mv := range resp.ModelVersions {
			if mv.Name == "" {
				continue
			}
			schema := mv.Name
			structName := mv.Name
			if mv.Version != "" {
				structName = fmt.Sprintf("%s:v%s", mv.Name, mv.Version)
			}

			mergedTags := make(map[string]string)
			var descPtr *string
			if rm, ok := regModels[mv.Name]; ok {
				for k, val := range rm.Tags {
					mergedTags[k] = val
				}
				if rm.Description != "" {
					d := rm.Description
					descPtr = &d
				}
			}
			for _, t := range mv.Tags {
				if t.Key != "" {
					mergedTags[t.Key] = t.Value
				}
			}
			if mv.Description != "" {
				d := mv.Description
				descPtr = &d
			}

			tagsJSON := ""
			if len(mergedTags) > 0 {
				if encoded, err := json.Marshal(mergedTags); err == nil {
					tagsJSON = string(encoded)
				}
			}

			versions = append(versions, discoveredVersion{
				Schema:       schema,
				Name:         structName,
				Description:  descPtr,
				Version:      mv.Version,
				CurrentStage: mv.CurrentStage,
				Source:       mv.Source,
				RunID:        mv.RunID,
				Status:       mv.Status,
				TagsJSON:     tagsJSON,
			})
		}
		if resp.NextPageToken == "" {
			break
		}
		pageToken = resp.NextPageToken
	}

	sort.Slice(versions, func(i, j int) bool {
		if versions[i].Schema != versions[j].Schema {
			return versions[i].Schema < versions[j].Schema
		}
		return versions[i].Name < versions[j].Name
	})

	return versions, nil
}
