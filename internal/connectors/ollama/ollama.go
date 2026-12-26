package ollama

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB safety cap
)

// Mode constants for the Ollama / OpenAI-compatible connector.
const (
	ModeOllama       = "ollama"
	ModeOpenAICompat = "openai_compat"
)

// Config holds configuration for an Ollama or OpenAI-compatible inference connector.
// Token must never be serialized or logged.
type Config struct {
	TargetID   string
	Mode       string // "ollama" (default) or "openai_compat"
	BaseURL    string
	Host       string
	Port       int
	Database   string
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for read-only model discovery
// against Ollama (/api/tags) and OpenAI-compatible (/v1/models) endpoints.
type Connector struct {
	cfg        Config
	httpClient *http.Client

	mu     sync.RWMutex
	models []discoveredModel
	loaded bool
}

type discoveredModel struct {
	Schema      string
	Name        string
	Description *string
	SizeBytes   int64
	Fields      []modelFieldAttr
}

type modelFieldAttr struct {
	Name        string
	Type        string
	Value       string
	Description string
}

// NewConnector creates a new read-only Ollama / OpenAI-compatible connector.
func NewConnector(cfg Config) *Connector {
	if cfg.Mode == "" {
		cfg.Mode = ModeOllama
	}
	return &Connector{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
	}
}

// Connect fetches and caches the model inventory in read-only mode.
func (c *Connector) Connect(ctx context.Context) error {
	models, err := c.fetchModels(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.models = models
	c.loaded = true
	c.mu.Unlock()
	return nil
}

// Ping verifies that the model discovery endpoint is reachable and returns valid JSON.
func (c *Connector) Ping(ctx context.Context) error {
	_, err := c.fetchModels(ctx)
	return err
}

// Close clears cached model state and closes idle HTTP connections.
func (c *Connector) Close() error {
	c.mu.Lock()
	c.models = nil
	c.loaded = false
	c.mu.Unlock()
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns basic connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if _, err := c.ensureLoaded(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    c.normalizedMode(),
		Version: "v1",
	}, nil
}

// DiscoverStructures returns one Structure (Type: "model_version") per discovered model.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	dbName := c.normalizedDatabaseName()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	models, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}

	structures := make([]connectors.Structure, 0, len(models))
	for _, m := range models {
		if !filter.AllowsObject(dbName, m.Schema, m.Name) {
			continue
		}
		structures = append(structures, connectors.Structure{
			Database:    dbName,
			Schema:      m.Schema,
			Name:        m.Name,
			Type:        "model_version",
			Description: m.Description,
		})
	}
	return structures, nil
}

// DiscoverFields returns metadata attributes (family, parameter_size, quantization_level, etc.)
// as canonical Fields for each discovered model within the effective scope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	dbName := c.normalizedDatabaseName()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	models, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}

	var fields []connectors.Field
	for _, m := range models {
		if !filter.AllowsObject(dbName, m.Schema, m.Name) {
			continue
		}
		for _, attr := range m.Fields {
			var defVal *string
			nullable := true
			if attr.Value != "" {
				v := attr.Value
				defVal = &v
				nullable = false
			}
			var desc *string
			if attr.Description != "" {
				d := attr.Description
				desc = &d
			}
			fields = append(fields, connectors.Field{
				Database:     dbName,
				Schema:       m.Schema,
				Table:        m.Name,
				Name:         attr.Name,
				Type:         attr.Type,
				Description:  desc,
				Nullable:     nullable,
				DefaultValue: defVal,
			})
		}
	}
	return fields, nil
}

// DiscoverStatistics returns model size in bytes when exposed by Ollama (/api/tags).
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	dbName := c.normalizedDatabaseName()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	models, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}

	var stats []connectors.Statistic
	for _, m := range models {
		if m.SizeBytes <= 0 {
			continue
		}
		if !filter.AllowsObject(dbName, m.Schema, m.Name) {
			continue
		}
		stats = append(stats, connectors.Statistic{
			Database: dbName,
			Schema:   m.Schema,
			Table:    m.Name,
			RowCount: 1,
			Size:     m.SizeBytes,
		})
	}
	return stats, nil
}

// DiscoverUsers returns an empty slice (model endpoints do not expose user catalogs in V1).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

func (c *Connector) ensureLoaded(ctx context.Context) ([]discoveredModel, error) {
	c.mu.RLock()
	if c.loaded {
		models := c.models
		c.mu.RUnlock()
		return models, nil
	}
	c.mu.RUnlock()

	if err := c.Connect(ctx); err != nil {
		return nil, err
	}
	c.mu.RLock()
	models := c.models
	c.mu.RUnlock()
	return models, nil
}

func (c *Connector) normalizedMode() string {
	if c.cfg.Mode == ModeOpenAICompat {
		return ModeOpenAICompat
	}
	return ModeOllama
}

func (c *Connector) normalizedDatabaseName() string {
	if c.cfg.Database != "" {
		return c.cfg.Database
	}
	return c.normalizedMode()
}

func (c *Connector) resolveEndpointURL() (string, error) {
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
		return "", fmt.Errorf("%s connector requires spec_url or host", c.normalizedMode())
	}

	base = strings.TrimRight(base, "/")
	if c.normalizedMode() == ModeOpenAICompat {
		if strings.HasSuffix(base, "/v1/models") {
			return base, nil
		}
		if strings.HasSuffix(base, "/v1") {
			return base + "/models", nil
		}
		return base + "/v1/models", nil
	}

	if strings.HasSuffix(base, "/api/tags") {
		return base, nil
	}
	return base + "/api/tags", nil
}

func (c *Connector) fetchModels(ctx context.Context) ([]discoveredModel, error) {
	endpoint, err := c.resolveEndpointURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, "invalid model endpoint URL", err)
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
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach model endpoint", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrConnectivityError, fmt.Sprintf("model endpoint returned HTTP %d", resp.StatusCode), nil)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to read model endpoint response", err)
	}
	if len(body) > maxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "model endpoint response exceeds maximum allowed size", nil)
	}

	if c.normalizedMode() == ModeOpenAICompat {
		return parseOpenAICompatModels(body)
	}
	return parseOllamaTags(body)
}

type ollamaTagsResponse struct {
	Models []struct {
		Name    string `json:"name"`
		Model   string `json:"model"`
		Size    int64  `json:"size"`
		Digest  string `json:"digest"`
		Details struct {
			Format            string `json:"format"`
			Family            string `json:"family"`
			ParameterSize     string `json:"parameter_size"`
			QuantizationLevel string `json:"quantization_level"`
		} `json:"details"`
	} `json:"models"`
}

func parseOllamaTags(body []byte) ([]discoveredModel, error) {
	var payload ollamaTagsResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to parse ollama /api/tags response", err)
	}

	models := make([]discoveredModel, 0, len(payload.Models))
	for _, m := range payload.Models {
		name := m.Name
		if name == "" {
			name = m.Model
		}
		if name == "" {
			continue
		}
		schema := m.Details.Family
		if schema == "" {
			schema = "default"
		}

		var descParts []string
		if m.Details.Family != "" {
			descParts = append(descParts, "family="+m.Details.Family)
		}
		if m.Details.ParameterSize != "" {
			descParts = append(descParts, "parameters="+m.Details.ParameterSize)
		}
		if m.Details.QuantizationLevel != "" {
			descParts = append(descParts, "quantization="+m.Details.QuantizationLevel)
		}
		if m.Details.Format != "" {
			descParts = append(descParts, "format="+m.Details.Format)
		}
		var desc *string
		if len(descParts) > 0 {
			d := strings.Join(descParts, ", ")
			desc = &d
		}

		attrs := []modelFieldAttr{
			{Name: "family", Type: "string", Value: m.Details.Family, Description: "Model architecture family"},
			{Name: "parameter_size", Type: "string", Value: m.Details.ParameterSize, Description: "Model parameter count"},
			{Name: "quantization_level", Type: "string", Value: m.Details.QuantizationLevel, Description: "Quantization scheme"},
			{Name: "format", Type: "string", Value: m.Details.Format, Description: "Model artifact format"},
			{Name: "digest", Type: "string", Value: m.Digest, Description: "Content digest"},
		}

		models = append(models, discoveredModel{
			Schema:      schema,
			Name:        name,
			Description: desc,
			SizeBytes:   m.Size,
			Fields:      attrs,
		})
	}
	return models, nil
}

type openAIModelsResponse struct {
	Object string `json:"object"`
	Data   []struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	} `json:"data"`
}

func parseOpenAICompatModels(body []byte) ([]discoveredModel, error) {
	var payload openAIModelsResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to parse /v1/models response", err)
	}

	models := make([]discoveredModel, 0, len(payload.Data))
	for _, m := range payload.Data {
		if m.ID == "" {
			continue
		}
		schema := m.OwnedBy
		if schema == "" {
			schema = "default"
		}
		var desc *string
		if m.OwnedBy != "" {
			d := "owned_by=" + m.OwnedBy
			desc = &d
		}

		createdStr := ""
		if m.Created > 0 {
			createdStr = strconv.FormatInt(m.Created, 10)
		}

		attrs := []modelFieldAttr{
			{Name: "owned_by", Type: "string", Value: m.OwnedBy, Description: "Model owner or provider"},
			{Name: "object", Type: "string", Value: m.Object, Description: "OpenAI object kind"},
			{Name: "created", Type: "integer", Value: createdStr, Description: "Unix creation timestamp"},
		}

		models = append(models, discoveredModel{
			Schema:      schema,
			Name:        m.ID,
			Description: desc,
			Fields:      attrs,
		})
	}
	return models, nil
}
