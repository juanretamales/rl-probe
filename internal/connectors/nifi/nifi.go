package nifi

import (
	"context"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config defines connection settings for the Apache NiFi connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Auth     restutil.AuthConfig
}

// Connector implements Read-Only V1 metadata discovery for Apache NiFi.
type Connector struct {
	cfg     Config
	client  *restutil.Client
	baseURL string
}

type systemDiagnosticsResponse struct {
	SystemDiagnostics struct {
		AggregateSnapshot struct {
			VersionInfo struct {
				NiFiVersion string `json:"niFiVersion"`
			} `json:"versionInfo"`
		} `json:"aggregateSnapshot"`
	} `json:"systemDiagnostics"`
}

type rootFlowResponse struct {
	ProcessGroupFlow struct {
		ID         string `json:"id"`
		Breadcrumb struct {
			Breadcrumb struct {
				Name string `json:"name"`
			} `json:"breadcrumb"`
		} `json:"breadcrumb"`
		Flow struct {
			ProcessGroups []struct {
				ID        string `json:"id"`
				Component struct {
					ID   string `json:"id"`
					Name string `json:"name"`
				} `json:"component"`
				Status struct {
					AggregateSnapshot struct {
						FlowFilesQueued int64 `json:"flowFilesQueued"`
					} `json:"aggregateSnapshot"`
				} `json:"status"`
			} `json:"processGroups"`
			Processors []struct {
				ID        string `json:"id"`
				Component struct {
					ID   string `json:"id"`
					Name string `json:"name"`
					Type string `json:"type"`
				} `json:"component"`
				Status struct {
					AggregateSnapshot struct {
						FlowFilesIn  int64 `json:"flowFilesIn"`
						FlowFilesOut int64 `json:"flowFilesOut"`
					} `json:"aggregateSnapshot"`
				} `json:"status"`
			} `json:"processors"`
		} `json:"flow"`
	} `json:"processGroupFlow"`
}

// NewConnector creates a new Read-Only Apache NiFi connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:    cfg,
		client: restutil.NewClient(),
	}
}

func (c *Connector) auth() restutil.AuthConfig {
	return c.cfg.Auth
}

func (c *Connector) ensureClient() error {
	if c.client == nil {
		c.client = restutil.NewClient()
	}
	if c.baseURL == "" {
		u, err := restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8080, "nifi")
		if err != nil {
			return err
		}
		c.baseURL = u
	}
	return nil
}

// Connect establishes and verifies connectivity to the NiFi REST API.
func (c *Connector) Connect(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	return c.Ping(ctx)
}

// Ping verifies that the NiFi API is reachable.
func (c *Connector) Ping(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	_, err := c.client.Get(ctx, c.baseURL, "/nifi-api/system-diagnostics", c.auth(), nil, "nifi")
	return err
}

// Close releases underlying HTTP client resources.
func (c *Connector) Close() error {
	if c.client != nil {
		c.client.Close()
	}
	return nil
}

// DiscoverMetadata returns NiFi engine and version metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}
	var diag systemDiagnosticsResponse
	if err := c.client.GetJSON(ctx, c.baseURL, "/nifi-api/system-diagnostics", c.auth(), nil, "nifi", &diag); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(diag.SystemDiagnostics.AggregateSnapshot.VersionInfo.NiFiVersion)
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "nifi",
		Version: ver,
	}, nil
}

func (c *Connector) fetchRootFlow(ctx context.Context) (*rootFlowResponse, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}
	var resp rootFlowResponse
	if err := c.client.GetJSON(ctx, c.baseURL, "/nifi-api/flow/process-groups/root", c.auth(), nil, "nifi", &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// DiscoverStructures lists process groups and processors under the root NiFi flow.
func (c *Connector) DiscoverStructures(ctx context.Context, scope map[string]any) ([]connectors.Structure, error) {
	resp, err := c.fetchRootFlow(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(scope)
	rootName := strings.TrimSpace(resp.ProcessGroupFlow.Breadcrumb.Breadcrumb.Name)
	if rootName == "" {
		rootName = "NiFi Flow"
	}

	var out []connectors.Structure
	for _, pg := range resp.ProcessGroupFlow.Flow.ProcessGroups {
		name := strings.TrimSpace(pg.Component.Name)
		if name == "" {
			name = pg.ID
		}
		if !filter.AllowsObject("root", rootName, name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: "root",
			Schema:   rootName,
			Name:     name,
			Type:     "process_group",
		})
	}
	for _, proc := range resp.ProcessGroupFlow.Flow.Processors {
		name := strings.TrimSpace(proc.Component.Name)
		if name == "" {
			name = proc.ID
		}
		if !filter.AllowsObject("root", rootName, name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: "root",
			Schema:   rootName,
			Name:     name,
			Type:     "processor",
		})
	}
	if len(out) == 0 && len(resp.ProcessGroupFlow.Flow.ProcessGroups) == 0 && len(resp.ProcessGroupFlow.Flow.Processors) == 0 {
		if filter.AllowsObject("root", "flow", rootName) {
			out = append(out, connectors.Structure{
				Database: "root",
				Schema:   "flow",
				Name:     rootName,
				Type:     "process_group",
			})
		}
	}
	return out, nil
}

// DiscoverFields returns standard FlowFile attribute fields for each discovered NiFi component.
func (c *Connector) DiscoverFields(ctx context.Context, scope map[string]any) ([]connectors.Field, error) {
	structures, err := c.DiscoverStructures(ctx, scope)
	if err != nil {
		return nil, err
	}
	attrs := []struct {
		name string
		typ  string
	}{
		{name: "uuid", typ: "string"},
		{name: "filename", typ: "string"},
		{name: "path", typ: "string"},
		{name: "mime.type", typ: "string"},
		{name: "fileSize", typ: "int64"},
	}

	var out []connectors.Field
	for _, st := range structures {
		for _, a := range attrs {
			out = append(out, connectors.Field{
				Database: st.Database,
				Schema:   st.Schema,
				Table:    st.Name,
				Name:     a.name,
				Type:     a.typ,
				Nullable: a.name == "mime.type",
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns FlowFile queue/throughput counts for discovered NiFi components.
func (c *Connector) DiscoverStatistics(ctx context.Context, scope map[string]any) ([]connectors.Statistic, error) {
	resp, err := c.fetchRootFlow(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(scope)
	rootName := strings.TrimSpace(resp.ProcessGroupFlow.Breadcrumb.Breadcrumb.Name)
	if rootName == "" {
		rootName = "NiFi Flow"
	}

	var out []connectors.Statistic
	for _, pg := range resp.ProcessGroupFlow.Flow.ProcessGroups {
		name := strings.TrimSpace(pg.Component.Name)
		if name == "" {
			name = pg.ID
		}
		if !filter.AllowsObject("root", rootName, name) {
			continue
		}
		out = append(out, connectors.Statistic{
			Database: "root",
			Schema:   rootName,
			Table:    name,
			RowCount: pg.Status.AggregateSnapshot.FlowFilesQueued,
		})
	}
	for _, proc := range resp.ProcessGroupFlow.Flow.Processors {
		name := strings.TrimSpace(proc.Component.Name)
		if name == "" {
			name = proc.ID
		}
		if !filter.AllowsObject("root", rootName, name) {
			continue
		}
		out = append(out, connectors.Statistic{
			Database: "root",
			Schema:   rootName,
			Table:    name,
			RowCount: proc.Status.AggregateSnapshot.FlowFilesIn,
		})
	}
	if len(out) == 0 && len(resp.ProcessGroupFlow.Flow.ProcessGroups) == 0 && len(resp.ProcessGroupFlow.Flow.Processors) == 0 {
		if filter.AllowsObject("root", "flow", rootName) {
			out = append(out, connectors.Statistic{
				Database: "root",
				Schema:   "flow",
				Table:    rootName,
				RowCount: 0,
			})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in Read-Only V1 for NiFi.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
