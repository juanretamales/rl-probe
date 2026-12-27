package rill

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config defines connection settings for the Rill Data connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Instance string
	Auth     restutil.AuthConfig
}

// Connector implements Read-Only V1 metadata discovery for Rill Runtime / Developer.
type Connector struct {
	cfg     Config
	client  *restutil.Client
	baseURL string
}

type pingResponse struct {
	Version string `json:"version"`
}

type resourceItem struct {
	Meta struct {
		Name struct {
			Kind string `json:"kind"`
			Name string `json:"name"`
		} `json:"name"`
	} `json:"meta"`
	MetricsView *struct {
		State struct {
			ValidSpec *struct {
				Dimensions []struct {
					Name        string `json:"name"`
					DisplayName string `json:"displayName"`
				} `json:"dimensions"`
				Measures []struct {
					Name        string `json:"name"`
					DisplayName string `json:"displayName"`
				} `json:"measures"`
			} `json:"validSpec"`
		} `json:"state"`
	} `json:"metricsView"`
	Model *struct {
		State struct {
			ResultTable string `json:"resultTable"`
		} `json:"state"`
	} `json:"model"`
	Source *struct {
		State struct {
			Table string `json:"table"`
		} `json:"state"`
	} `json:"source"`
}

type resourcesResponse struct {
	Resources []resourceItem `json:"resources"`
}

// NewConnector creates a new Read-Only Rill connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:    cfg,
		client: restutil.NewClient(),
	}
}

func (c *Connector) instanceID() string {
	if strings.TrimSpace(c.cfg.Instance) != "" {
		return strings.TrimSpace(c.cfg.Instance)
	}
	return "default"
}

func (c *Connector) ensureClient() error {
	if c.client == nil {
		c.client = restutil.NewClient()
	}
	if c.baseURL == "" {
		u, err := restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 9009, "rill")
		if err != nil {
			return err
		}
		c.baseURL = u
	}
	return nil
}

// Connect establishes and verifies connectivity to the Rill Runtime API.
func (c *Connector) Connect(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	return c.Ping(ctx)
}

// Ping verifies that the Rill Runtime /v1/ping endpoint is reachable.
func (c *Connector) Ping(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	_, err := c.client.Get(ctx, c.baseURL, "/v1/ping", c.cfg.Auth, nil, "rill")
	return err
}

// Close releases underlying HTTP client resources.
func (c *Connector) Close() error {
	if c.client != nil {
		c.client.Close()
	}
	return nil
}

// DiscoverMetadata returns Rill engine and runtime version metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}
	var resp pingResponse
	if err := c.client.GetJSON(ctx, c.baseURL, "/v1/ping", c.cfg.Auth, nil, "rill", &resp); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(resp.Version)
	if ver == "" {
		ver = "v1"
	}
	return &connectors.Metadata{
		Name:    "rill",
		Version: ver,
	}, nil
}

func normalizeKind(kind string) string {
	idx := strings.LastIndex(kind, ".")
	if idx >= 0 && idx+1 < len(kind) {
		kind = kind[idx+1:]
	}
	return strings.ToLower(strings.TrimSpace(kind))
}

func (c *Connector) fetchResources(ctx context.Context) ([]resourceItem, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}
	path := fmt.Sprintf("/v1/instances/%s/resources", url.PathEscape(c.instanceID()))
	var resp resourcesResponse
	if err := c.client.GetJSON(ctx, c.baseURL, path, c.cfg.Auth, nil, "rill", &resp); err != nil {
		return nil, err
	}
	return resp.Resources, nil
}

// DiscoverStructures lists Rill resources (sources, models, metrics views, dashboards).
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	resources, err := c.fetchResources(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	inst := c.instanceID()

	var out []connectors.Structure
	for _, r := range resources {
		name := strings.TrimSpace(r.Meta.Name.Name)
		if name == "" {
			continue
		}
		kind := normalizeKind(r.Meta.Name.Kind)
		if kind == "" {
			kind = "resource"
		}
		if !filter.AllowsObject(inst, kind, name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: inst,
			Schema:   kind,
			Name:     name,
			Type:     kind,
		})
	}
	return out, nil
}

// DiscoverFields returns dimensions/measures for metrics views or standard resource fields.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	resources, err := c.fetchResources(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	inst := c.instanceID()

	var out []connectors.Field
	for _, r := range resources {
		name := strings.TrimSpace(r.Meta.Name.Name)
		if name == "" {
			continue
		}
		kind := normalizeKind(r.Meta.Name.Kind)
		if kind == "" {
			kind = "resource"
		}
		if !filter.AllowsObject(inst, kind, name) {
			continue
		}

		added := false
		if r.MetricsView != nil && r.MetricsView.State.ValidSpec != nil {
			for _, d := range r.MetricsView.State.ValidSpec.Dimensions {
				out = append(out, connectors.Field{
					Database: inst,
					Schema:   kind,
					Table:    name,
					Name:     d.Name,
					Type:     "dimension",
					Nullable: true,
				})
				added = true
			}
			for _, m := range r.MetricsView.State.ValidSpec.Measures {
				out = append(out, connectors.Field{
					Database: inst,
					Schema:   kind,
					Table:    name,
					Name:     m.Name,
					Type:     "measure",
					Nullable: false,
				})
				added = true
			}
		}
		if !added {
			out = append(out,
				connectors.Field{
					Database: inst,
					Schema:   kind,
					Table:    name,
					Name:     "resource_name",
					Type:     "string",
					IsPK:     true,
					Nullable: false,
				},
				connectors.Field{
					Database: inst,
					Schema:   kind,
					Table:    name,
					Name:     "resource_kind",
					Type:     "string",
					Nullable: false,
				},
			)
		}
	}
	return out, nil
}

// DiscoverStatistics returns basic entries for discovered Rill resources.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structures, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structures))
	for _, st := range structures {
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: 0,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in Read-Only V1 for Rill.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
