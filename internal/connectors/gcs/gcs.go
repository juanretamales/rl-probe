package gcs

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

// Config holds configuration for a read-only Google Cloud Storage / fake-gcs-server connector.
type Config struct {
	TargetID   string
	BaseURL    string
	Host       string
	Port       int
	Project    string
	Bucket     string
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Google Cloud Storage JSON API v1 (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only GCS connector.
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
			return "", fmt.Errorf("gcs invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) != "" {
		port := c.cfg.Port
		if port <= 0 {
			port = 4443
		}
		return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
	}
	return "https://storage.googleapis.com", nil
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create gcs request", nil)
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
		return domain.NewError(domain.ErrConnectivityError, "failed to reach gcs endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read gcs response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "gcs response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "gcs authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("gcs returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid gcs JSON response", nil)
		}
	}
	return nil
}

type bucketsListResp struct {
	Items []struct {
		Name string `json:"name"`
	} `json:"items"`
}

type objectsListResp struct {
	Items []struct {
		Name string `json:"name"`
		Size string `json:"size"`
	} `json:"items"`
}

func (c *Connector) listBuckets(ctx context.Context) ([]string, error) {
	if strings.TrimSpace(c.cfg.Bucket) != "" {
		return []string{strings.TrimSpace(c.cfg.Bucket)}, nil
	}
	path := "/storage/v1/b"
	if strings.TrimSpace(c.cfg.Project) != "" {
		path += "?project=" + url.QueryEscape(strings.TrimSpace(c.cfg.Project))
	}
	var resp bucketsListResp
	if err := c.doGetJSON(ctx, path, &resp); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(resp.Items))
	for _, b := range resp.Items {
		if b.Name != "" {
			out = append(out, b.Name)
		}
	}
	sort.Strings(out)
	return out, nil
}

type objAgg struct {
	count int64
	bytes int64
}

func (c *Connector) summarizeBucket(ctx context.Context, bucket string) (map[string]*objAgg, error) {
	var resp objectsListResp
	path := fmt.Sprintf("/storage/v1/b/%s/o?maxResults=1000", url.PathEscape(bucket))
	if err := c.doGetJSON(ctx, path, &resp); err != nil {
		return nil, err
	}
	aggs := make(map[string]*objAgg)
	for _, obj := range resp.Items {
		prefix := "_root"
		if idx := strings.Index(obj.Name, "/"); idx > 0 {
			prefix = obj.Name[:idx]
		}
		agg, ok := aggs[prefix]
		if !ok {
			agg = &objAgg{}
			aggs[prefix] = agg
		}
		agg.count++
		sz, _ := strconv.ParseInt(obj.Size, 10, 64)
		agg.bytes += sz
	}
	return aggs, nil
}

// Connect verifies GCS connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies GCS bucket listing or configured bucket reachability.
func (c *Connector) Ping(ctx context.Context) error {
	if strings.TrimSpace(c.cfg.Bucket) != "" {
		_, err := c.summarizeBucket(ctx, strings.TrimSpace(c.cfg.Bucket))
		return err
	}
	_, err := c.listBuckets(ctx)
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns GCS connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "gcs",
		Version: "v1",
	}, nil
}

// DiscoverStructures returns GCS buckets and top-level object prefixes within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	buckets, err := c.listBuckets(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0)
	for _, b := range buckets {
		if filter.HasDatabases && !filter.AllowsDatabase(b) {
			continue
		}
		aggs, err := c.summarizeBucket(ctx, b)
		if err != nil {
			return nil, err
		}
		if len(aggs) == 0 {
			if filter.AllowsObject(b, b, b) {
				out = append(out, connectors.Structure{
					Database: b,
					Schema:   b,
					Name:     b,
					Type:     "bucket",
				})
			}
			continue
		}
		prefixes := make([]string, 0, len(aggs))
		for p := range aggs {
			prefixes = append(prefixes, p)
		}
		sort.Strings(prefixes)
		for _, p := range prefixes {
			if !filter.AllowsObject(b, b, p) {
				continue
			}
			out = append(out, connectors.Structure{
				Database: b,
				Schema:   b,
				Name:     p,
				Type:     "object_prefix",
			})
		}
	}
	return out, nil
}

// DiscoverFields returns standard GCS object metadata fields for allowed prefixes/buckets.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	stdFields := []struct {
		name string
		typ  string
		pk   bool
	}{
		{"name", "string", true},
		{"size_bytes", "int64", false},
		{"content_type", "string", false},
		{"updated", "timestamp", false},
		{"etag", "string", false},
	}
	out := make([]connectors.Field, 0, len(structs)*len(stdFields))
	for _, st := range structs {
		for _, sf := range stdFields {
			out = append(out, connectors.Field{
				Database: st.Database,
				Schema:   st.Schema,
				Table:    st.Name,
				Name:     sf.name,
				Type:     sf.typ,
				IsPK:     sf.pk,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns object counts and byte sizes per allowed GCS prefix/bucket.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	buckets, err := c.listBuckets(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0)
	for _, b := range buckets {
		if filter.HasDatabases && !filter.AllowsDatabase(b) {
			continue
		}
		aggs, err := c.summarizeBucket(ctx, b)
		if err != nil {
			return nil, err
		}
		if len(aggs) == 0 {
			if filter.AllowsObject(b, b, b) {
				out = append(out, connectors.Statistic{Database: b, Schema: b, Table: b})
			}
			continue
		}
		prefixes := make([]string, 0, len(aggs))
		for p := range aggs {
			prefixes = append(prefixes, p)
		}
		sort.Strings(prefixes)
		for _, p := range prefixes {
			if !filter.AllowsObject(b, b, p) {
				continue
			}
			agg := aggs[p]
			out = append(out, connectors.Statistic{
				Database: b,
				Schema:   b,
				Table:    p,
				RowCount: agg.count,
				Size:     agg.bytes,
			})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
