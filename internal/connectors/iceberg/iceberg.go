package iceberg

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

// Config holds configuration for a read-only Apache Iceberg REST Catalog connector.
type Config struct {
	TargetID   string
	BaseURL    string
	Host       string
	Port       int
	Database   string
	Prefix     string
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Apache Iceberg REST Catalog (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Apache Iceberg REST Catalog connector.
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
			return "", fmt.Errorf("iceberg_rest invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("iceberg_rest requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 8181
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "iceberg"
}

func (c *Connector) prefixPath() string {
	p := strings.Trim(strings.TrimSpace(c.cfg.Prefix), "/")
	if p == "" {
		return "/v1"
	}
	return "/v1/" + p
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create iceberg_rest request", nil)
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
		return domain.NewError(domain.ErrConnectivityError, "failed to reach iceberg_rest endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read iceberg_rest response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "iceberg_rest response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "iceberg_rest authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("iceberg_rest returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid iceberg_rest JSON response", nil)
		}
	}
	return nil
}

// Connect verifies Iceberg REST Catalog connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks /v1/config on the Iceberg REST Catalog.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doGetJSON(ctx, "/v1/config", &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Iceberg REST Catalog metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var cfgResp struct {
		Defaults map[string]string `json:"defaults"`
	}
	if err := c.doGetJSON(ctx, "/v1/config", &cfgResp); err != nil {
		return nil, err
	}
	ver := "v1"
	if fv, ok := cfgResp.Defaults["format-version"]; ok && fv != "" {
		ver = "v" + fv
	}
	return &connectors.Metadata{
		Name:    "iceberg_rest",
		Version: ver,
	}, nil
}

type namespacesResp struct {
	Namespaces [][]string `json:"namespaces"`
}

type tablesResp struct {
	Identifiers []struct {
		Namespace []string `json:"namespace"`
		Name      string   `json:"name"`
	} `json:"identifiers"`
}

type tableLoadResp struct {
	Metadata struct {
		FormatVersion     int   `json:"format-version"`
		CurrentSchemaID   int   `json:"current-schema-id"`
		CurrentSnapshotID int64 `json:"current-snapshot-id"`
		Schemas           []struct {
			SchemaID int `json:"schema-id"`
			Fields   []struct {
				ID       int    `json:"id"`
				Name     string `json:"name"`
				Required bool   `json:"required"`
				Type     any    `json:"type"`
				Doc      string `json:"doc"`
			} `json:"fields"`
		} `json:"schemas"`
		Snapshots []struct {
			SnapshotID int64             `json:"snapshot-id"`
			Summary    map[string]string `json:"summary"`
		} `json:"snapshots"`
	} `json:"metadata"`
}

func (c *Connector) listNamespaces(ctx context.Context) ([]string, error) {
	var resp namespacesResp
	if err := c.doGetJSON(ctx, c.prefixPath()+"/namespaces", &resp); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(resp.Namespaces))
	for _, parts := range resp.Namespaces {
		if len(parts) > 0 {
			out = append(out, strings.Join(parts, "."))
		}
	}
	sort.Strings(out)
	return out, nil
}

func (c *Connector) listTables(ctx context.Context, ns string) ([]string, error) {
	var resp tablesResp
	path := fmt.Sprintf("%s/namespaces/%s/tables", c.prefixPath(), url.PathEscape(ns))
	if err := c.doGetJSON(ctx, path, &resp); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(resp.Identifiers))
	for _, id := range resp.Identifiers {
		if id.Name != "" {
			out = append(out, id.Name)
		}
	}
	sort.Strings(out)
	return out, nil
}

// DiscoverStructures returns Iceberg tables across allowed namespaces.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	namespaces, err := c.listNamespaces(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0)
	for _, ns := range namespaces {
		if filter.HasSchemas && !filter.AllowsObject(dbName, ns, "_any") {
			// Check schema filter via AllowsObject with any table when HasTables is false,
			// or simply check tables inside if HasTables is set.
			if !filter.HasTables {
				continue
			}
		}
		tables, err := c.listTables(ctx, ns)
		if err != nil {
			return nil, err
		}
		for _, tbl := range tables {
			if !filter.AllowsObject(dbName, ns, tbl) {
				continue
			}
			out = append(out, connectors.Structure{
				Database: dbName,
				Schema:   ns,
				Name:     tbl,
				Type:     "iceberg_table",
			})
		}
	}
	return out, nil
}

// DiscoverFields extracts current schema columns from Iceberg table metadata.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, st := range structs {
		path := fmt.Sprintf("%s/namespaces/%s/tables/%s",
			c.prefixPath(), url.PathEscape(st.Schema), url.PathEscape(st.Name))
		var tbl tableLoadResp
		if err := c.doGetJSON(ctx, path, &tbl); err != nil {
			return nil, err
		}
		if len(tbl.Metadata.Schemas) == 0 {
			continue
		}
		active := tbl.Metadata.Schemas[len(tbl.Metadata.Schemas)-1]
		for _, s := range tbl.Metadata.Schemas {
			if s.SchemaID == tbl.Metadata.CurrentSchemaID {
				active = s
				break
			}
		}
		for _, f := range active.Fields {
			var desc *string
			if d := strings.TrimSpace(f.Doc); d != "" {
				desc = &d
			}
			out = append(out, connectors.Field{
				Database:    st.Database,
				Schema:      st.Schema,
				Table:       st.Name,
				Name:        f.Name,
				Type:        formatIcebergType(f.Type),
				Description: desc,
				Nullable:    !f.Required,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics extracts snapshot summary metrics (total-records, total-files-size) for Iceberg tables.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(structs))
	for _, st := range structs {
		path := fmt.Sprintf("%s/namespaces/%s/tables/%s",
			c.prefixPath(), url.PathEscape(st.Schema), url.PathEscape(st.Name))
		var tbl tableLoadResp
		if err := c.doGetJSON(ctx, path, &tbl); err != nil {
			return nil, err
		}
		var rowCount, sizeBytes int64
		for _, snap := range tbl.Metadata.Snapshots {
			if snap.SnapshotID == tbl.Metadata.CurrentSnapshotID || tbl.Metadata.CurrentSnapshotID == 0 {
				if v, ok := snap.Summary["total-records"]; ok {
					rowCount, _ = strconv.ParseInt(v, 10, 64)
				}
				if v, ok := snap.Summary["total-files-size"]; ok {
					sizeBytes, _ = strconv.ParseInt(v, 10, 64)
				}
				if snap.SnapshotID == tbl.Metadata.CurrentSnapshotID {
					break
				}
			}
		}
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: rowCount,
			Size:     sizeBytes,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

func formatIcebergType(t any) string {
	switch v := t.(type) {
	case string:
		return v
	case map[string]any:
		if tp, ok := v["type"].(string); ok && tp != "" {
			return tp
		}
		return "complex"
	default:
		return "unknown"
	}
}
