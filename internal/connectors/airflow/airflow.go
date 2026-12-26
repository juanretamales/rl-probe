package airflow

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

// Config holds configuration for a read-only Apache Airflow REST API v1 connector.
type Config struct {
	TargetID   string
	BaseURL    string
	Host       string
	Port       int
	Database   string
	User       string
	Password   string `json:"-" yaml:"-"`
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Apache Airflow (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Apache Airflow connector.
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
			return "", fmt.Errorf("airflow invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("airflow requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 8080
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "airflow"
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) (int, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return 0, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return 0, domain.NewError(domain.ErrQueryError, "failed to create airflow request", nil)
	}
	if c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	} else if c.cfg.Token != "" {
		hdr := strings.TrimSpace(c.cfg.AuthHeader)
		if hdr == "" {
			req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
		} else {
			req.Header.Set(hdr, c.cfg.Token)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, domain.NewError(domain.ErrConnectivityError, "failed to reach airflow endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, "failed to read airflow response", nil)
	}
	if len(body) > maxResponseBytes {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, "airflow response exceeds maximum allowed size", nil)
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return resp.StatusCode, domain.NewError(domain.ErrCredentialError, "airflow authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, fmt.Sprintf("airflow returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return resp.StatusCode, domain.NewError(domain.ErrQueryError, "invalid airflow JSON response", nil)
		}
	}
	return resp.StatusCode, nil
}

// Connect verifies Airflow REST API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks Airflow /api/v1/version endpoint.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	_, err := c.doGetJSON(ctx, "/api/v1/version", &out)
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

type versionResp struct {
	Version string `json:"version"`
}

// DiscoverMetadata returns Apache Airflow version metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var v versionResp
	if _, err := c.doGetJSON(ctx, "/api/v1/version", &v); err != nil {
		return nil, err
	}
	ver := v.Version
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "airflow",
		Version: ver,
	}, nil
}

type dagsResp struct {
	Dags []struct {
		DagID       string `json:"dag_id"`
		Description string `json:"description"`
		Schedule    any    `json:"schedule_interval"`
	} `json:"dags"`
}

type tasksResp struct {
	Tasks []struct {
		TaskID            string   `json:"task_id"`
		OperatorName      string   `json:"operator_name"`
		DownstreamTaskIDs []string `json:"downstream_task_ids"`
	} `json:"tasks"`
}

type dagRunsResp struct {
	TotalEntries int64 `json:"total_entries"`
}

// DiscoverStructures returns DAGs from /api/v1/dags within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	var resp dagsResp
	if _, err := c.doGetJSON(ctx, "/api/v1/dags?limit=200", &resp); err != nil {
		return nil, err
	}

	sort.Slice(resp.Dags, func(i, j int) bool { return resp.Dags[i].DagID < resp.Dags[j].DagID })
	out := make([]connectors.Structure, 0, len(resp.Dags))
	for _, d := range resp.Dags {
		if d.DagID == "" || !filter.AllowsObject(dbName, "dags", d.DagID) {
			continue
		}
		var desc *string
		if s := strings.TrimSpace(d.Description); s != "" {
			desc = &s
		}
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      "dags",
			Name:        d.DagID,
			Type:        "dag",
			Description: desc,
		})
	}
	return out, nil
}

// DiscoverFields returns tasks of each allowed DAG as Fields (Name: task_id, Type: operator_name).
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, st := range structs {
		var tr tasksResp
		if _, err := c.doGetJSON(ctx, "/api/v1/dags/"+url.PathEscape(st.Name)+"/tasks", &tr); err != nil {
			return nil, err
		}
		sort.Slice(tr.Tasks, func(i, j int) bool { return tr.Tasks[i].TaskID < tr.Tasks[j].TaskID })
		for _, tk := range tr.Tasks {
			op := tk.OperatorName
			if op == "" {
				op = "operator"
			}
			var desc *string
			if len(tk.DownstreamTaskIDs) > 0 {
				d := "downstream: " + strings.Join(tk.DownstreamTaskIDs, ", ")
				desc = &d
			}
			out = append(out, connectors.Field{
				Database:    st.Database,
				Schema:      st.Schema,
				Table:       st.Name,
				Name:        tk.TaskID,
				Type:        op,
				Description: desc,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns total DAG run counts per allowed DAG.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(structs))
	for _, st := range structs {
		var runs dagRunsResp
		if _, err := c.doGetJSON(ctx, "/api/v1/dags/"+url.PathEscape(st.Name)+"/dagRuns?limit=1", &runs); err != nil {
			return nil, err
		}
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: runs.TotalEntries,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
