package qdrant

import (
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

// Config holds configuration for a read-only Qdrant REST connector.
type Config struct {
	TargetID   string
	BaseURL    string
	Host       string
	Port       int
	Database   string
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Qdrant Vector Database (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Qdrant connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
	}
}

func (c *Connector) resolveBaseURL() (string, error) {
	if strings.TrimSpace(c.cfg.BaseURL) != "" {
		u, err := url.Parse(strings.TrimSpace(c.cfg.BaseURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("qdrant invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("qdrant requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 6333
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "qdrant"
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create qdrant request", nil)
	}
	if c.cfg.Token != "" {
		headerName := strings.TrimSpace(c.cfg.AuthHeader)
		if headerName == "" {
			headerName = "api-key"
		}
		req.Header.Set(headerName, c.cfg.Token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach qdrant endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read qdrant response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "qdrant response exceeds maximum allowed size", nil)
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "qdrant authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("qdrant returned HTTP %d", resp.StatusCode), nil)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return domain.NewError(domain.ErrQueryError, "invalid qdrant JSON response", nil)
	}
	return nil
}

// Connect verifies Qdrant connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies that Qdrant is reachable.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doGetJSON(ctx, "/collections", &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

type rootBanner struct {
	Version string `json:"version"`
}

// DiscoverMetadata returns Qdrant engine metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var banner rootBanner
	if err := c.doGetJSON(ctx, "/", &banner); err != nil {
		return nil, err
	}
	ver := banner.Version
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "qdrant",
		Version: ver,
	}, nil
}

type listCollectionsResp struct {
	Result struct {
		Collections []struct {
			Name string `json:"name"`
		} `json:"collections"`
	} `json:"result"`
}

type collectionInfoResp struct {
	Result struct {
		PointsCount  int64 `json:"points_count"`
		VectorsCount int64 `json:"vectors_count"`
		Config       struct {
			Params struct {
				Vectors json.RawMessage `json:"vectors"`
			} `json:"params"`
		} `json:"config"`
		PayloadSchema map[string]struct {
			DataType string `json:"data_type"`
		} `json:"payload_schema"`
	} `json:"result"`
}

func (c *Connector) listCollections(ctx context.Context) ([]string, error) {
	var resp listCollectionsResp
	if err := c.doGetJSON(ctx, "/collections", &resp); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(resp.Result.Collections))
	for _, col := range resp.Result.Collections {
		if col.Name != "" {
			names = append(names, col.Name)
		}
	}
	sort.Strings(names)
	return names, nil
}

// DiscoverStructures returns one Structure (Type: "vector_collection") per allowed Qdrant collection.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	cols, err := c.listCollections(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(cols))
	for _, name := range cols {
		if !filter.AllowsObject(dbName, "collections", name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "collections",
			Name:     name,
			Type:     "vector_collection",
		})
	}
	return out, nil
}

// DiscoverFields returns vector configurations and indexed payload fields for allowed collections.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	cols, err := c.listCollections(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, name := range cols {
		if !filter.AllowsObject(dbName, "collections", name) {
			continue
		}
		var info collectionInfoResp
		if err := c.doGetJSON(ctx, "/collections/"+url.PathEscape(name), &info); err != nil {
			return nil, err
		}

		// Parse single vector config vs named vectors map
		var singleVec struct {
			Size     int    `json:"size"`
			Distance string `json:"distance"`
		}
		if err := json.Unmarshal(info.Result.Config.Params.Vectors, &singleVec); err == nil && singleVec.Size > 0 {
			out = append(out, connectors.Field{
				Database: dbName,
				Schema:   "collections",
				Table:    name,
				Name:     "vector",
				Type:     fmt.Sprintf("vector<%d,%s>", singleVec.Size, singleVec.Distance),
			})
		} else {
			var namedVecs map[string]struct {
				Size     int    `json:"size"`
				Distance string `json:"distance"`
			}
			if err := json.Unmarshal(info.Result.Config.Params.Vectors, &namedVecs); err == nil {
				vecNames := make([]string, 0, len(namedVecs))
				for k := range namedVecs {
					vecNames = append(vecNames, k)
				}
				sort.Strings(vecNames)
				for _, vn := range vecNames {
					vc := namedVecs[vn]
					out = append(out, connectors.Field{
						Database: dbName,
						Schema:   "collections",
						Table:    name,
						Name:     "vector." + vn,
						Type:     fmt.Sprintf("vector<%d,%s>", vc.Size, vc.Distance),
					})
				}
			}
		}

		// Payload indexed fields
		pKeys := make([]string, 0, len(info.Result.PayloadSchema))
		for k := range info.Result.PayloadSchema {
			pKeys = append(pKeys, k)
		}
		sort.Strings(pKeys)
		for _, pk := range pKeys {
			out = append(out, connectors.Field{
				Database: dbName,
				Schema:   "collections",
				Table:    name,
				Name:     "payload." + pk,
				Type:     info.Result.PayloadSchema[pk].DataType,
				Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns points_count per allowed Qdrant collection.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	cols, err := c.listCollections(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(cols))
	for _, name := range cols {
		if !filter.AllowsObject(dbName, "collections", name) {
			continue
		}
		var info collectionInfoResp
		if err := c.doGetJSON(ctx, "/collections/"+url.PathEscape(name), &info); err != nil {
			return nil, err
		}
		count := info.Result.PointsCount
		if count == 0 && info.Result.VectorsCount > 0 {
			count = info.Result.VectorsCount
		}
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   "collections",
			Table:    name,
			RowCount: count,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice because Qdrant OSS does not expose internal users via REST.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
