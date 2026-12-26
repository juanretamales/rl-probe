package bigquery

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

// Config holds configuration for a read-only Google BigQuery REST API v2 connector.
type Config struct {
	TargetID  string
	BaseURL   string
	ProjectID string
	DatasetID string
	Token     string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Google BigQuery (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only BigQuery connector.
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
			return "", fmt.Errorf("bigquery invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	return "https://bigquery.googleapis.com/bigquery/v2", nil
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	if strings.TrimSpace(c.cfg.ProjectID) == "" {
		return domain.NewError(domain.ErrConfigurationError, "bigquery requires project_id (database or service_name)", nil)
	}
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create bigquery request", nil)
	}
	if c.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach bigquery endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read bigquery response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "bigquery response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "bigquery authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("bigquery returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid bigquery JSON response", nil)
		}
	}
	return nil
}

// Connect verifies BigQuery API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping lists datasets (maxResults=1) to verify connectivity and credentials.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	path := fmt.Sprintf("/projects/%s/datasets?maxResults=1", url.PathEscape(c.cfg.ProjectID))
	return c.doGetJSON(ctx, path, &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns BigQuery connector metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "bigquery",
		Version: "v2",
	}, nil
}

type datasetsListResp struct {
	Datasets []struct {
		DatasetReference struct {
			DatasetID string `json:"datasetId"`
		} `json:"datasetReference"`
	} `json:"datasets"`
}

type tablesListResp struct {
	Tables []struct {
		TableReference struct {
			TableID string `json:"tableId"`
		} `json:"tableReference"`
		Type string `json:"type"`
	} `json:"tables"`
}

type bqField struct {
	Name        string    `json:"name"`
	Type        string    `json:"type"`
	Mode        string    `json:"mode"`
	Description string    `json:"description"`
	Fields      []bqField `json:"fields"`
}

type tableDetailResp struct {
	Description string `json:"description"`
	NumRows     string `json:"numRows"`
	NumBytes    string `json:"numBytes"`
	Schema      struct {
		Fields []bqField `json:"fields"`
	} `json:"schema"`
}

func (c *Connector) listDatasets(ctx context.Context) ([]string, error) {
	if strings.TrimSpace(c.cfg.DatasetID) != "" {
		return []string{strings.TrimSpace(c.cfg.DatasetID)}, nil
	}
	var resp datasetsListResp
	path := fmt.Sprintf("/projects/%s/datasets?maxResults=200", url.PathEscape(c.cfg.ProjectID))
	if err := c.doGetJSON(ctx, path, &resp); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(resp.Datasets))
	for _, ds := range resp.Datasets {
		if ds.DatasetReference.DatasetID != "" {
			out = append(out, ds.DatasetReference.DatasetID)
		}
	}
	sort.Strings(out)
	return out, nil
}

// DiscoverStructures returns BigQuery tables and views across allowed datasets.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	if !filter.AllowsDatabase(c.cfg.ProjectID) {
		return []connectors.Structure{}, nil
	}

	datasets, err := c.listDatasets(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0)
	for _, ds := range datasets {
		var tblResp tablesListResp
		path := fmt.Sprintf("/projects/%s/datasets/%s/tables?maxResults=500",
			url.PathEscape(c.cfg.ProjectID), url.PathEscape(ds))
		if err := c.doGetJSON(ctx, path, &tblResp); err != nil {
			return nil, err
		}
		for _, tbl := range tblResp.Tables {
			name := tbl.TableReference.TableID
			if name == "" || !filter.AllowsObject(c.cfg.ProjectID, ds, name) {
				continue
			}
			stType := "table"
			if strings.Contains(strings.ToUpper(tbl.Type), "VIEW") {
				stType = "view"
			}
			out = append(out, connectors.Structure{
				Database: c.cfg.ProjectID,
				Schema:   ds,
				Name:     name,
				Type:     stType,
			})
		}
	}
	return out, nil
}

// DiscoverFields extracts flattened BigQuery column schemas (including nested RECORDs).
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, st := range structs {
		var detail tableDetailResp
		path := fmt.Sprintf("/projects/%s/datasets/%s/tables/%s",
			url.PathEscape(c.cfg.ProjectID), url.PathEscape(st.Schema), url.PathEscape(st.Name))
		if err := c.doGetJSON(ctx, path, &detail); err != nil {
			return nil, err
		}
		flattenBQFields(st.Database, st.Schema, st.Name, "", detail.Schema.Fields, &out)
	}
	return out, nil
}

func flattenBQFields(projectID, datasetID, tableName, prefix string, fields []bqField, out *[]connectors.Field) {
	for _, f := range fields {
		fullName := f.Name
		if prefix != "" {
			fullName = prefix + "." + f.Name
		}
		var desc *string
		if d := strings.TrimSpace(f.Description); d != "" {
			desc = &d
		}
		*out = append(*out, connectors.Field{
			Database:    projectID,
			Schema:      datasetID,
			Table:       tableName,
			Name:        fullName,
			Type:        f.Type,
			Description: desc,
			Nullable:    !strings.EqualFold(f.Mode, "REQUIRED"),
		})
		if len(f.Fields) > 0 {
			flattenBQFields(projectID, datasetID, tableName, fullName, f.Fields, out)
		}
	}
}

// DiscoverStatistics returns numRows and numBytes per allowed BigQuery table.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(structs))
	for _, st := range structs {
		var detail tableDetailResp
		path := fmt.Sprintf("/projects/%s/datasets/%s/tables/%s",
			url.PathEscape(c.cfg.ProjectID), url.PathEscape(st.Schema), url.PathEscape(st.Name))
		if err := c.doGetJSON(ctx, path, &detail); err != nil {
			return nil, err
		}
		rc, _ := strconv.ParseInt(detail.NumRows, 10, 64)
		sz, _ := strconv.ParseInt(detail.NumBytes, 10, 64)
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: rc,
			Size:     sz,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
