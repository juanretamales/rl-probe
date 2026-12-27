package atlas

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config defines connection settings for the Apache Atlas connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	TypeName string
	Auth     restutil.AuthConfig
}

// Connector implements Read-Only V1 metadata discovery for Apache Atlas.
type Connector struct {
	cfg     Config
	client  *restutil.Client
	baseURL string
}

type versionResponse struct {
	Version string `json:"Version"`
	Name    string `json:"Name"`
}

type searchEntity struct {
	GUID        string         `json:"guid"`
	TypeName    string         `json:"typeName"`
	DisplayText string         `json:"displayText"`
	Attributes  map[string]any `json:"attributes"`
}

type basicSearchResponse struct {
	Entities []searchEntity `json:"entities"`
}

type entityDetailResponse struct {
	Entity struct {
		GUID       string         `json:"guid"`
		TypeName   string         `json:"typeName"`
		Attributes map[string]any `json:"attributes"`
	} `json:"entity"`
	ReferredEntities map[string]struct {
		TypeName   string         `json:"typeName"`
		Attributes map[string]any `json:"attributes"`
	} `json:"referredEntities"`
}

// NewConnector creates a new Read-Only Apache Atlas connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:    cfg,
		client: restutil.NewClient(),
	}
}

func (c *Connector) ensureClient() error {
	if c.client == nil {
		c.client = restutil.NewClient()
	}
	if c.baseURL == "" {
		u, err := restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 21000, "atlas")
		if err != nil {
			return err
		}
		c.baseURL = u
	}
	return nil
}

// Connect establishes and verifies connectivity to Apache Atlas.
func (c *Connector) Connect(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	return c.Ping(ctx)
}

// Ping verifies Atlas reachability via /api/atlas/admin/version.
func (c *Connector) Ping(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	_, err := c.client.Get(ctx, c.baseURL, "/api/atlas/admin/version", c.cfg.Auth, nil, "atlas")
	return err
}

// Close closes underlying HTTP client resources.
func (c *Connector) Close() error {
	if c.client != nil {
		c.client.Close()
	}
	return nil
}

// DiscoverMetadata returns Apache Atlas engine and version metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}
	var resp versionResponse
	if err := c.client.GetJSON(ctx, c.baseURL, "/api/atlas/admin/version", c.cfg.Auth, nil, "atlas", &resp); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(resp.Version)
	if ver == "" {
		ver = "v2"
	}
	return &connectors.Metadata{
		Name:    "atlas",
		Version: ver,
	}, nil
}

func (c *Connector) searchEntities(ctx context.Context) ([]searchEntity, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}
	typeName := strings.TrimSpace(c.cfg.TypeName)
	if typeName == "" {
		typeName = "DataSet"
	}
	path := fmt.Sprintf("/api/atlas/v2/search/basic?typeName=%s&limit=200", url.QueryEscape(typeName))
	var resp basicSearchResponse
	if err := c.client.GetJSON(ctx, c.baseURL, path, c.cfg.Auth, nil, "atlas", &resp); err != nil {
		return nil, err
	}
	return resp.Entities, nil
}

func entityName(e searchEntity) string {
	if n, ok := e.Attributes["name"].(string); ok && strings.TrimSpace(n) != "" {
		return strings.TrimSpace(n)
	}
	if strings.TrimSpace(e.DisplayText) != "" {
		return strings.TrimSpace(e.DisplayText)
	}
	if qn, ok := e.Attributes["qualifiedName"].(string); ok && strings.TrimSpace(qn) != "" {
		return strings.TrimSpace(qn)
	}
	return e.GUID
}

// DiscoverStructures lists DataSet/Asset entities registered in Apache Atlas.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	entities, err := c.searchEntities(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	var out []connectors.Structure
	for _, e := range entities {
		name := entityName(e)
		schema := strings.TrimSpace(e.TypeName)
		if schema == "" {
			schema = "atlas"
		}
		if !filter.AllowsObject("atlas", schema, name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: "atlas",
			Schema:   schema,
			Name:     name,
			Type:     schema,
		})
	}
	return out, nil
}

// DiscoverFields returns referred column entities or standard Atlas entity attributes.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	entities, err := c.searchEntities(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	var out []connectors.Field
	for _, e := range entities {
		name := entityName(e)
		schema := strings.TrimSpace(e.TypeName)
		if schema == "" {
			schema = "atlas"
		}
		if !filter.AllowsObject("atlas", schema, name) {
			continue
		}

		added := false
		if e.GUID != "" {
			var detail entityDetailResponse
			path := fmt.Sprintf("/api/atlas/v2/entity/guid/%s", url.PathEscape(e.GUID))
			if err := c.client.GetJSON(ctx, c.baseURL, path, c.cfg.Auth, nil, "atlas", &detail); err == nil {
				for _, ref := range detail.ReferredEntities {
					if strings.Contains(strings.ToLower(ref.TypeName), "column") {
						colName, _ := ref.Attributes["name"].(string)
						colType, _ := ref.Attributes["dataType"].(string)
						if colType == "" {
							colType, _ = ref.Attributes["type"].(string)
						}
						if colType == "" {
							colType = "string"
						}
						if colName != "" {
							out = append(out, connectors.Field{
								Database: "atlas",
								Schema:   schema,
								Table:    name,
								Name:     colName,
								Type:     colType,
								Nullable: true,
							})
							added = true
						}
					}
				}
			}
		}
		if !added {
			out = append(out,
				connectors.Field{Database: "atlas", Schema: schema, Table: name, Name: "guid", Type: "string", IsPK: true},
				connectors.Field{Database: "atlas", Schema: schema, Table: name, Name: "qualifiedName", Type: "string"},
				connectors.Field{Database: "atlas", Schema: schema, Table: name, Name: "name", Type: "string"},
			)
		}
	}
	return out, nil
}

// DiscoverStatistics returns basic entries for discovered Atlas entities.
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

// DiscoverUsers returns an empty slice in Read-Only V1 for Apache Atlas.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
