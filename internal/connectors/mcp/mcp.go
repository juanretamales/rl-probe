package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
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
	maxPages           = 50
	mcpSchemaName      = "tools"
)

// Config holds configuration for a read-only MCP (Model Context Protocol) connector.
// Token must never be serialized or logged.
type Config struct {
	TargetID   string
	Endpoint   string
	Host       string
	Port       int
	Database   string
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for read-only MCP tool discovery
// via JSON-RPC `tools/list` over HTTP. It never invokes `tools/call`.
type Connector struct {
	cfg        Config
	httpClient *http.Client

	mu     sync.RWMutex
	tools  []mcpTool
	loaded bool
}

type mcpTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema mcpInputSchema `json:"inputSchema"`
}

type mcpInputSchema struct {
	Type       string                    `json:"type"`
	Properties map[string]mcpSchemaProp  `json:"properties"`
	Required   []string                  `json:"required"`
}

type mcpSchemaProp struct {
	Type        string `json:"type"`
	Description string `json:"description"`
}

// NewConnector creates a new read-only MCP metadata connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
	}
}

// Connect executes read-only `tools/list` discovery and caches the tool catalog.
func (c *Connector) Connect(ctx context.Context) error {
	tools, err := c.fetchTools(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.tools = tools
	c.loaded = true
	c.mu.Unlock()
	return nil
}

// Ping verifies that the MCP server responds to read-only `tools/list`.
func (c *Connector) Ping(ctx context.Context) error {
	_, err := c.fetchToolsPage(ctx, "")
	return err
}

// Close clears cached tool state and closes idle HTTP connections.
func (c *Connector) Close() error {
	c.mu.Lock()
	c.tools = nil
	c.loaded = false
	c.mu.Unlock()
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns basic MCP connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if _, err := c.ensureLoaded(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "mcp",
		Version: "2.0",
	}, nil
}

// DiscoverStructures returns one Structure (Type: "tool") per MCP tool within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	dbName := c.normalizedDatabaseName()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	tools, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}

	structures := make([]connectors.Structure, 0, len(tools))
	for _, tool := range tools {
		if !filter.AllowsObject(dbName, mcpSchemaName, tool.Name) {
			continue
		}
		structures = append(structures, connectors.Structure{
			Database:    dbName,
			Schema:      mcpSchemaName,
			Name:        tool.Name,
			Type:        "tool",
			Description: strPtrIfNotEmpty(tool.Description),
		})
	}
	return structures, nil
}

// DiscoverFields returns inputSchema.properties as canonical Fields for each MCP tool,
// with Nullable derived from inputSchema.required.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	dbName := c.normalizedDatabaseName()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	tools, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}

	var fields []connectors.Field
	for _, tool := range tools {
		if !filter.AllowsObject(dbName, mcpSchemaName, tool.Name) {
			continue
		}
		requiredSet := make(map[string]bool, len(tool.InputSchema.Required))
		for _, reqName := range tool.InputSchema.Required {
			requiredSet[reqName] = true
		}

		propNames := make([]string, 0, len(tool.InputSchema.Properties))
		for propName := range tool.InputSchema.Properties {
			propNames = append(propNames, propName)
		}
		sort.Strings(propNames)

		for _, propName := range propNames {
			prop := tool.InputSchema.Properties[propName]
			propType := prop.Type
			if propType == "" {
				propType = "any"
			}
			fields = append(fields, connectors.Field{
				Database:    dbName,
				Schema:      mcpSchemaName,
				Table:       tool.Name,
				Name:        propName,
				Type:        propType,
				Description: strPtrIfNotEmpty(prop.Description),
				Nullable:    !requiredSet[propName],
			})
		}
	}
	return fields, nil
}

// DiscoverStatistics returns an empty slice for MCP servers (Read-Only metadata).
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	return []connectors.Statistic{}, nil
}

// DiscoverUsers returns an empty slice for MCP servers (Read-Only metadata).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

func (c *Connector) ensureLoaded(ctx context.Context) ([]mcpTool, error) {
	c.mu.RLock()
	if c.loaded {
		tools := c.tools
		c.mu.RUnlock()
		return tools, nil
	}
	c.mu.RUnlock()

	if err := c.Connect(ctx); err != nil {
		return nil, err
	}
	c.mu.RLock()
	tools := c.tools
	c.mu.RUnlock()
	return tools, nil
}

func (c *Connector) normalizedDatabaseName() string {
	if c.cfg.Database != "" {
		return c.cfg.Database
	}
	return "mcp"
}

func (c *Connector) resolveEndpointURL() (string, error) {
	if c.cfg.Endpoint != "" {
		return strings.TrimSpace(c.cfg.Endpoint), nil
	}
	if c.cfg.Host == "" {
		return "", fmt.Errorf("mcp connector requires spec_url or host")
	}
	host := strings.TrimSpace(c.cfg.Host)
	if strings.HasPrefix(host, "http://") || strings.HasPrefix(host, "https://") {
		return host, nil
	}
	scheme := "http://"
	if c.cfg.Port == 443 {
		scheme = "https://"
	}
	if c.cfg.Port > 0 && !strings.Contains(host, ":") {
		return fmt.Sprintf("%s%s:%d/mcp", scheme, host, c.cfg.Port), nil
	}
	return scheme + strings.TrimRight(host, "/") + "/mcp", nil
}

type jsonRPCRequest struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      int            `json:"id"`
	Method  string         `json:"method"`
	Params  map[string]any `json:"params,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Result  *struct {
		Tools      []mcpTool `json:"tools"`
		NextCursor string    `json:"nextCursor"`
	} `json:"result"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (c *Connector) fetchTools(ctx context.Context) ([]mcpTool, error) {
	var all []mcpTool
	cursor := ""
	for page := 0; page < maxPages; page++ {
		resp, err := c.fetchToolsPage(ctx, cursor)
		if err != nil {
			return nil, err
		}
		all = append(all, resp.Result.Tools...)
		if resp.Result.NextCursor == "" {
			break
		}
		cursor = resp.Result.NextCursor
	}
	sort.Slice(all, func(i, j int) bool {
		return all[i].Name < all[j].Name
	})
	return all, nil
}

func (c *Connector) fetchToolsPage(ctx context.Context, cursor string) (*jsonRPCResponse, error) {
	endpoint, err := c.resolveEndpointURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}

	params := map[string]any{}
	if cursor != "" {
		params["cursor"] = cursor
	}

	// Strictly read-only JSON-RPC introspection: tools/list only.
	reqBody, err := json.Marshal(jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      1,
		Method:  "tools/list",
		Params:  params,
	})
	if err != nil {
		return nil, domain.NewError(domain.ErrInternalError, "failed to encode MCP JSON-RPC request", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody))
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, "invalid mcp endpoint URL", err)
	}
	req.Header.Set("Content-Type", "application/json")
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
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach mcp server", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrConnectivityError, fmt.Sprintf("mcp server returned HTTP %d", resp.StatusCode), nil)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to read mcp server response", err)
	}
	if len(body) > maxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "mcp server response exceeds maximum allowed size", nil)
	}

	var rpcResp jsonRPCResponse
	if err := json.Unmarshal(body, &rpcResp); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to parse mcp JSON-RPC response", err)
	}
	if rpcResp.Error != nil {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("mcp tools/list error (%d): %s", rpcResp.Error.Code, rpcResp.Error.Message), nil)
	}
	if rpcResp.Result == nil {
		return nil, domain.NewError(domain.ErrQueryError, "mcp tools/list returned empty result", nil)
	}
	return &rpcResp, nil
}

func strPtrIfNotEmpty(s string) *string {
	if s == "" {
		return nil
	}
	v := s
	return &v
}
