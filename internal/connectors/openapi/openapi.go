package openapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"

	"gopkg.in/yaml.v3"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxSpecBytes       = 32 * 1024 * 1024 // 32 MiB safety cap
	maxRefDepth        = 2
)

var httpMethods = []string{"GET", "POST", "PUT", "PATCH", "DELETE"}

// Config holds configuration for an OpenAPI/Swagger connector instance.
// Token must never be serialized or logged.
type Config struct {
	TargetID   string
	SpecURL    string
	SpecFile   string
	Host       string
	Port       int
	Database   string
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for OpenAPI 3.x and Swagger 2.0 specs.
type Connector struct {
	cfg        Config
	httpClient *http.Client

	mu   sync.RWMutex
	spec *specDoc
}

// NewConnector creates a new OpenAPI/Swagger metadata connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
	}
}

// Connect loads and parses the OpenAPI/Swagger specification.
func (c *Connector) Connect(ctx context.Context) error {
	doc, err := c.fetchAndParse(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.spec = doc
	c.mu.Unlock()
	return nil
}

// Ping verifies that the OpenAPI/Swagger specification is reachable and valid.
func (c *Connector) Ping(ctx context.Context) error {
	_, err := c.fetchAndParse(ctx)
	return err
}

// Close releases cached specification state and idle HTTP connections.
func (c *Connector) Close() error {
	c.mu.Lock()
	c.spec = nil
	c.mu.Unlock()
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns the API title and version from the specification info block.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	doc, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}
	name := doc.Info.Title
	if name == "" {
		name = c.cfg.TargetID
	}
	return &connectors.Metadata{
		Name:    name,
		Version: doc.Info.Version,
	}, nil
}

// DiscoverStructures emits one Structure per HTTP method + path in the specification.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	doc, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}

	dbName := c.normalizedDatabaseName(doc)
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	paths := sortedPathKeys(doc.Paths)
	var structures []connectors.Structure

	for _, p := range paths {
		item := doc.Paths[p]
		for _, method := range httpMethods {
			op := item.operationFor(method)
			if op == nil {
				continue
			}

			schemaName := firstTagOrDefault(op.Tags)
			structName := fmt.Sprintf("%s %s", method, p)

			if !filter.AllowsObject(dbName, schemaName, structName) {
				continue
			}

			desc := strPtrIfNotEmpty(op.Summary)
			if desc == nil {
				desc = strPtrIfNotEmpty(op.Description)
			}

			structures = append(structures, connectors.Structure{
				Database:    dbName,
				Schema:      schemaName,
				Name:        structName,
				Type:        "endpoint",
				Description: desc,
			})
		}
	}

	return structures, nil
}

// DiscoverFields extracts parameters, requestBody properties, and 200/201 response properties.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	doc, err := c.ensureLoaded(ctx)
	if err != nil {
		return nil, err
	}

	dbName := c.normalizedDatabaseName(doc)
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	paths := sortedPathKeys(doc.Paths)
	var allFields []connectors.Field

	for _, p := range paths {
		item := doc.Paths[p]
		for _, method := range httpMethods {
			op := item.operationFor(method)
			if op == nil {
				continue
			}

			schemaName := firstTagOrDefault(op.Tags)
			tableName := fmt.Sprintf("%s %s", method, p)

			if !filter.AllowsObject(dbName, schemaName, tableName) {
				continue
			}

			opFields := c.extractOperationFields(doc, dbName, schemaName, tableName, item.Parameters, op)
			allFields = append(allFields, opFields...)
		}
	}

	return allFields, nil
}

// DiscoverStatistics returns an empty slice for OpenAPI specs (Read-Only metadata).
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	return []connectors.Statistic{}, nil
}

// DiscoverUsers returns an empty slice for OpenAPI specs (Read-Only metadata).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

func (c *Connector) ensureLoaded(ctx context.Context) (*specDoc, error) {
	c.mu.RLock()
	doc := c.spec
	c.mu.RUnlock()
	if doc != nil {
		return doc, nil
	}
	if err := c.Connect(ctx); err != nil {
		return nil, err
	}
	c.mu.RLock()
	doc = c.spec
	c.mu.RUnlock()
	return doc, nil
}

func (c *Connector) fetchAndParse(ctx context.Context) (*specDoc, error) {
	var raw []byte
	var err error

	if c.cfg.SpecFile != "" {
		raw, err = os.ReadFile(c.cfg.SpecFile)
		if err != nil {
			return nil, domain.NewError(domain.ErrConnectivityError, "failed to read openapi spec_file", err)
		}
	} else {
		specURL, urlErr := c.resolveSpecURL()
		if urlErr != nil {
			return nil, domain.NewError(domain.ErrConfigurationError, urlErr.Error(), nil)
		}
		raw, err = c.fetchURL(ctx, specURL)
		if err != nil {
			return nil, err
		}
	}

	doc, err := parseSpec(raw)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to parse openapi specification", err)
	}
	return doc, nil
}

func (c *Connector) resolveSpecURL() (string, error) {
	if c.cfg.SpecURL != "" {
		return c.cfg.SpecURL, nil
	}
	if c.cfg.Host == "" {
		return "", fmt.Errorf("openapi connector requires spec_url, spec_file, or host")
	}

	base := strings.TrimSpace(c.cfg.Host)
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		if c.cfg.Port > 0 && !strings.Contains(base, ":") {
			base = fmt.Sprintf("https://%s:%d", base, c.cfg.Port)
		} else {
			base = "https://" + base
		}
	}
	if c.cfg.Database != "" {
		base = strings.TrimRight(base, "/") + "/" + strings.TrimLeft(c.cfg.Database, "/")
	}
	return base, nil
}

func (c *Connector) fetchURL(ctx context.Context, specURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, specURL, nil)
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, "invalid openapi spec_url", err)
	}
	req.Header.Set("Accept", "application/json, application/yaml, text/yaml, */*")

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
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to fetch openapi specification", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrConnectivityError, fmt.Sprintf("openapi spec endpoint returned HTTP %d", resp.StatusCode), nil)
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSpecBytes))
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to read openapi specification body", err)
	}
	return data, nil
}

func parseSpec(raw []byte) (*specDoc, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("empty specification")
	}

	var doc specDoc
	if bytes.HasPrefix(trimmed, []byte("{")) {
		if err := json.Unmarshal(trimmed, &doc); err != nil {
			return nil, err
		}
	} else {
		if err := yaml.Unmarshal(trimmed, &doc); err != nil {
			return nil, err
		}
	}

	if doc.OpenAPI == "" && doc.Swagger == "" {
		return nil, fmt.Errorf("missing openapi or swagger version field")
	}
	return &doc, nil
}

func (c *Connector) normalizedDatabaseName(doc *specDoc) string {
	if c.cfg.TargetID != "" {
		return c.cfg.TargetID
	}
	if doc != nil && doc.Info.Title != "" {
		return slugify(doc.Info.Title)
	}
	return "openapi"
}

func slugify(s string) string {
	var b strings.Builder
	lastDash := false
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	res := strings.Trim(b.String(), "-")
	if res == "" {
		return "openapi"
	}
	return res
}

func firstTagOrDefault(tags []string) string {
	for _, t := range tags {
		if strings.TrimSpace(t) != "" {
			return t
		}
	}
	return "default"
}

func strPtrIfNotEmpty(s string) *string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	return &s
}

func sortedPathKeys(paths map[string]pathItem) []string {
	keys := make([]string, 0, len(paths))
	for k := range paths {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (c *Connector) extractOperationFields(
	doc *specDoc,
	dbName, schemaName, tableName string,
	pathParams []*paramObject,
	op *operationObject,
) []connectors.Field {
	var fields []connectors.Field
	seen := make(map[string]bool)

	addField := func(f connectors.Field) {
		if f.Name == "" || seen[f.Name] {
			return
		}
		seen[f.Name] = true
		fields = append(fields, f)
	}

	// Merge path-level and operation-level parameters; operation overrides path-level.
	mergedParams := mergeParameters(pathParams, op.Parameters)
	for _, p := range mergedParams {
		if p == nil {
			continue
		}
		if p.In == "body" && p.Schema != nil {
			// Swagger 2.0 body parameter
			for _, f := range doc.extractSchemaFields(dbName, schemaName, tableName, p.Schema, 0, make(map[string]bool)) {
				addField(f)
			}
			continue
		}
		if p.In != "path" && p.In != "query" && p.In != "header" && p.In != "formData" {
			continue
		}
		fieldType := resolveParamType(doc, p)
		addField(connectors.Field{
			Database:    dbName,
			Schema:      schemaName,
			Table:       tableName,
			Name:        p.Name,
			Type:        fieldType,
			Description: strPtrIfNotEmpty(p.Description),
			Nullable:    !p.Required,
		})
	}

	// OpenAPI 3.x requestBody
	if op.RequestBody != nil {
		if bodySchema := firstMediaSchema(op.RequestBody.Content); bodySchema != nil {
			for _, f := range doc.extractSchemaFields(dbName, schemaName, tableName, bodySchema, 0, make(map[string]bool)) {
				addField(f)
			}
		}
	}

	// Responses 200 / 201 (OpenAPI 3.x content or Swagger 2.0 schema)
	for _, code := range []string{"200", "201"} {
		resp, ok := op.Responses[code]
		if !ok || resp == nil {
			continue
		}
		var respSchema *schemaObject
		if resp.Schema != nil {
			respSchema = resp.Schema
		} else if len(resp.Content) > 0 {
			respSchema = firstMediaSchema(resp.Content)
		}
		if respSchema != nil {
			for _, f := range doc.extractSchemaFields(dbName, schemaName, tableName, respSchema, 0, make(map[string]bool)) {
				addField(f)
			}
		}
	}

	return fields
}

func mergeParameters(pathParams, opParams []*paramObject) []*paramObject {
	if len(pathParams) == 0 {
		return opParams
	}
	type paramKey struct {
		name string
		in   string
	}
	idx := make(map[paramKey]int, len(pathParams))
	out := make([]*paramObject, 0, len(pathParams)+len(opParams))

	for _, p := range pathParams {
		if p == nil {
			continue
		}
		k := paramKey{name: p.Name, in: p.In}
		idx[k] = len(out)
		out = append(out, p)
	}
	for _, p := range opParams {
		if p == nil {
			continue
		}
		k := paramKey{name: p.Name, in: p.In}
		if pos, exists := idx[k]; exists {
			out[pos] = p
		} else {
			idx[k] = len(out)
			out = append(out, p)
		}
	}
	return out
}

func firstMediaSchema(content map[string]*mediaTypeObject) *schemaObject {
	if len(content) == 0 {
		return nil
	}
	if mt, ok := content["application/json"]; ok && mt != nil && mt.Schema != nil {
		return mt.Schema
	}
	keys := make([]string, 0, len(content))
	for k := range content {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if mt := content[k]; mt != nil && mt.Schema != nil {
			return mt.Schema
		}
	}
	return nil
}

func resolveParamType(doc *specDoc, p *paramObject) string {
	if p.Schema != nil {
		return doc.resolveSchemaType(p.Schema, 0, make(map[string]bool))
	}
	if p.Type == "array" && p.Items != nil {
		return "array<" + doc.resolveSchemaType(p.Items, 0, make(map[string]bool)) + ">"
	}
	if p.Type != "" {
		if p.Format != "" {
			return p.Type + "(" + p.Format + ")"
		}
		return p.Type
	}
	return "string"
}

func (doc *specDoc) resolveRef(ref string) *schemaObject {
	if ref == "" {
		return nil
	}
	const oas3Prefix = "#/components/schemas/"
	const swg2Prefix = "#/definitions/"

	switch {
	case strings.HasPrefix(ref, oas3Prefix):
		if doc.Components != nil && doc.Components.Schemas != nil {
			return doc.Components.Schemas[strings.TrimPrefix(ref, oas3Prefix)]
		}
	case strings.HasPrefix(ref, swg2Prefix):
		if doc.Definitions != nil {
			return doc.Definitions[strings.TrimPrefix(ref, swg2Prefix)]
		}
	}
	return nil
}

func (doc *specDoc) resolveSchemaType(s *schemaObject, depth int, visited map[string]bool) string {
	if s == nil {
		return "any"
	}
	if s.Ref != "" {
		if depth >= maxRefDepth || visited[s.Ref] {
			return "object"
		}
		visited[s.Ref] = true
		defer delete(visited, s.Ref)
		if target := doc.resolveRef(s.Ref); target != nil {
			return doc.resolveSchemaType(target, depth+1, visited)
		}
		return "object"
	}
	if s.Type == "array" {
		if s.Items != nil {
			return "array<" + doc.resolveSchemaType(s.Items, depth, visited) + ">"
		}
		return "array"
	}
	if s.Type != "" {
		if s.Format != "" {
			return s.Type + "(" + s.Format + ")"
		}
		return s.Type
	}
	if len(s.Properties) > 0 || len(s.AllOf) > 0 {
		return "object"
	}
	return "any"
}

func (doc *specDoc) extractSchemaFields(
	dbName, schemaName, tableName string,
	s *schemaObject,
	depth int,
	visited map[string]bool,
) []connectors.Field {
	if s == nil {
		return nil
	}

	if s.Ref != "" {
		if depth >= maxRefDepth || visited[s.Ref] {
			return nil
		}
		visited[s.Ref] = true
		defer delete(visited, s.Ref)
		target := doc.resolveRef(s.Ref)
		if target == nil {
			return nil
		}
		return doc.extractSchemaFields(dbName, schemaName, tableName, target, depth+1, visited)
	}

	// Unwrap top-level array response/request schemas to inspect item properties.
	if s.Type == "array" && s.Items != nil {
		return doc.extractSchemaFields(dbName, schemaName, tableName, s.Items, depth, visited)
	}

	var fields []connectors.Field

	// Support allOf composition
	for _, sub := range s.AllOf {
		fields = append(fields, doc.extractSchemaFields(dbName, schemaName, tableName, sub, depth, visited)...)
	}

	if len(s.Properties) == 0 {
		return fields
	}

	requiredSet := make(map[string]bool, len(s.Required))
	for _, req := range s.Required {
		requiredSet[req] = true
	}

	propNames := make([]string, 0, len(s.Properties))
	for name := range s.Properties {
		propNames = append(propNames, name)
	}
	sort.Strings(propNames)

	for _, name := range propNames {
		prop := s.Properties[name]
		if prop == nil {
			continue
		}
		propType := doc.resolveSchemaType(prop, depth, visited)
		desc := strPtrIfNotEmpty(prop.Description)
		if desc == nil && prop.Ref != "" {
			if target := doc.resolveRef(prop.Ref); target != nil {
				desc = strPtrIfNotEmpty(target.Description)
			}
		}

		fields = append(fields, connectors.Field{
			Database:    dbName,
			Schema:      schemaName,
			Table:       tableName,
			Name:        name,
			Type:        propType,
			Description: desc,
			Nullable:    !requiredSet[name],
		})
	}

	return fields
}

// --- OpenAPI 3.x / Swagger 2.0 minimal AST ---

type specDoc struct {
	OpenAPI     string                   `json:"openapi" yaml:"openapi"`
	Swagger     string                   `json:"swagger" yaml:"swagger"`
	Info        specInfo                 `json:"info" yaml:"info"`
	Paths       map[string]pathItem      `json:"paths" yaml:"paths"`
	Components  *specComponents          `json:"components" yaml:"components"`
	Definitions map[string]*schemaObject `json:"definitions" yaml:"definitions"`
}

type specInfo struct {
	Title       string `json:"title" yaml:"title"`
	Version     string `json:"version" yaml:"version"`
	Description string `json:"description" yaml:"description"`
}

type specComponents struct {
	Schemas map[string]*schemaObject `json:"schemas" yaml:"schemas"`
}

type pathItem struct {
	Parameters []*paramObject   `json:"parameters" yaml:"parameters"`
	Get        *operationObject `json:"get" yaml:"get"`
	Post       *operationObject `json:"post" yaml:"post"`
	Put        *operationObject `json:"put" yaml:"put"`
	Patch      *operationObject `json:"patch" yaml:"patch"`
	Delete     *operationObject `json:"delete" yaml:"delete"`
}

func (p pathItem) operationFor(method string) *operationObject {
	switch method {
	case "GET":
		return p.Get
	case "POST":
		return p.Post
	case "PUT":
		return p.Put
	case "PATCH":
		return p.Patch
	case "DELETE":
		return p.Delete
	default:
		return nil
	}
}

type operationObject struct {
	Tags        []string               `json:"tags" yaml:"tags"`
	Summary     string                 `json:"summary" yaml:"summary"`
	Description string                 `json:"description" yaml:"description"`
	Parameters  []*paramObject         `json:"parameters" yaml:"parameters"`
	RequestBody *requestBodyObject     `json:"requestBody" yaml:"requestBody"`
	Responses   map[string]*respObject `json:"responses" yaml:"responses"`
}

type paramObject struct {
	Name        string        `json:"name" yaml:"name"`
	In          string        `json:"in" yaml:"in"`
	Description string        `json:"description" yaml:"description"`
	Required    bool          `json:"required" yaml:"required"`
	Schema      *schemaObject `json:"schema" yaml:"schema"`
	Type        string        `json:"type" yaml:"type"`
	Format      string        `json:"format" yaml:"format"`
	Items       *schemaObject `json:"items" yaml:"items"`
}

type requestBodyObject struct {
	Description string                      `json:"description" yaml:"description"`
	Required    bool                        `json:"required" yaml:"required"`
	Content     map[string]*mediaTypeObject `json:"content" yaml:"content"`
}

type respObject struct {
	Description string                      `json:"description" yaml:"description"`
	Content     map[string]*mediaTypeObject `json:"content" yaml:"content"`
	Schema      *schemaObject               `json:"schema" yaml:"schema"` // Swagger 2.0
}

type mediaTypeObject struct {
	Schema *schemaObject `json:"schema" yaml:"schema"`
}

type schemaObject struct {
	Ref         string                   `json:"$ref" yaml:"$ref"`
	Type        string                   `json:"type" yaml:"type"`
	Format      string                   `json:"format" yaml:"format"`
	Description string                   `json:"description" yaml:"description"`
	Required    []string                 `json:"required" yaml:"required"`
	Properties  map[string]*schemaObject `json:"properties" yaml:"properties"`
	Items       *schemaObject            `json:"items" yaml:"items"`
	AllOf       []*schemaObject          `json:"allOf" yaml:"allOf"`
}
