package pubsub

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config defines connection settings for the GCP Pub/Sub connector.
type Config struct {
	TargetID  string
	BaseURL   string
	Host      string
	Port      int
	ProjectID string
	Auth      restutil.AuthConfig
}

// Connector implements Read-Only V1 metadata discovery for GCP Pub/Sub (and its emulator).
type Connector struct {
	cfg     Config
	client  *restutil.Client
	baseURL string
}

type topicsResponse struct {
	Topics []struct {
		Name string `json:"name"`
	} `json:"topics"`
}

type subscriptionsResponse struct {
	Subscriptions []struct {
		Name  string `json:"name"`
		Topic string `json:"topic"`
	} `json:"subscriptions"`
}

// NewConnector creates a new Read-Only GCP Pub/Sub connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:    cfg,
		client: restutil.NewClient(),
	}
}

func (c *Connector) projectID() string {
	if strings.TrimSpace(c.cfg.ProjectID) != "" {
		return strings.TrimSpace(c.cfg.ProjectID)
	}
	return "local-gcp"
}

func (c *Connector) auth() restutil.AuthConfig {
	return c.cfg.Auth
}

func (c *Connector) ensureClient() error {
	if c.client == nil {
		c.client = restutil.NewClient()
	}
	if c.baseURL == "" {
		u, err := restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8085, "pubsub")
		if err != nil {
			return err
		}
		c.baseURL = u
	}
	return nil
}

// Connect establishes and verifies connectivity to the Pub/Sub API.
func (c *Connector) Connect(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	return c.Ping(ctx)
}

// Ping verifies that the Pub/Sub endpoint is reachable.
func (c *Connector) Ping(ctx context.Context) error {
	if err := c.ensureClient(); err != nil {
		return err
	}
	path := fmt.Sprintf("/v1/projects/%s/topics", url.PathEscape(c.projectID()))
	_, err := c.client.Get(ctx, c.baseURL, path, c.auth(), nil, "pubsub")
	return err
}

// Close releases underlying HTTP client resources.
func (c *Connector) Close() error {
	if c.client != nil {
		c.client.Close()
	}
	return nil
}

// DiscoverMetadata returns engine and project metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "pubsub",
		Version: "v1",
	}, nil
}

func shortResourceName(full string) string {
	idx := strings.LastIndex(full, "/")
	if idx >= 0 && idx+1 < len(full) {
		return full[idx+1:]
	}
	return full
}

// DiscoverStructures lists Pub/Sub topics and subscriptions in the configured project.
func (c *Connector) DiscoverStructures(ctx context.Context, scope map[string]any) ([]connectors.Structure, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(scope)
	project := c.projectID()

	var tResp topicsResponse
	tPath := fmt.Sprintf("/v1/projects/%s/topics", url.PathEscape(project))
	if err := c.client.GetJSON(ctx, c.baseURL, tPath, c.auth(), nil, "pubsub", &tResp); err != nil {
		return nil, err
	}

	var sResp subscriptionsResponse
	sPath := fmt.Sprintf("/v1/projects/%s/subscriptions", url.PathEscape(project))
	if err := c.client.GetJSON(ctx, c.baseURL, sPath, c.auth(), nil, "pubsub", &sResp); err != nil {
		return nil, err
	}

	var out []connectors.Structure
	for _, t := range tResp.Topics {
		name := shortResourceName(t.Name)
		if !filter.AllowsObject(project, "topics", name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: project,
			Schema:   "topics",
			Name:     name,
			Type:     "topic",
		})
	}
	for _, s := range sResp.Subscriptions {
		name := shortResourceName(s.Name)
		if !filter.AllowsObject(project, "subscriptions", name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: project,
			Schema:   "subscriptions",
			Name:     name,
			Type:     "subscription",
		})
	}
	return out, nil
}

// DiscoverFields returns standard Pub/Sub message schema fields for each discovered resource.
func (c *Connector) DiscoverFields(ctx context.Context, scope map[string]any) ([]connectors.Field, error) {
	structures, err := c.DiscoverStructures(ctx, scope)
	if err != nil {
		return nil, err
	}
	schemaFields := []struct {
		name string
		typ  string
	}{
		{name: "message_id", typ: "string"},
		{name: "data", typ: "bytes"},
		{name: "attributes", typ: "map<string,string>"},
		{name: "publish_time", typ: "timestamp"},
		{name: "ordering_key", typ: "string"},
	}

	var out []connectors.Field
	for _, st := range structures {
		for _, sf := range schemaFields {
			out = append(out, connectors.Field{
				Database: st.Database,
				Schema:   st.Schema,
				Table:    st.Name,
				Name:     sf.name,
				Type:     sf.typ,
				Nullable: sf.name == "ordering_key" || sf.name == "attributes",
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns basic counts for discovered Pub/Sub topics and subscriptions.
func (c *Connector) DiscoverStatistics(ctx context.Context, scope map[string]any) ([]connectors.Statistic, error) {
	structures, err := c.DiscoverStructures(ctx, scope)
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

// DiscoverUsers returns an empty slice in Read-Only V1 for Pub/Sub.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
