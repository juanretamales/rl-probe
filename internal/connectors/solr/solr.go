package solr

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only Apache Solr REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Apache Solr (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Apache Solr connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8983, "solr")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "solr"
}

// Connect verifies Solr API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Solr /solr/admin/cores?action=STATUS&wt=json.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/solr/admin/cores?action=STATUS&wt=json", c.cfg.Auth, nil, "solr")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Solr version from /solr/admin/info/system?wt=json.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var sys struct {
		Lucene struct {
			SolrSpecVersion string `json:"solr-spec-version"`
		} `json:"lucene"`
	}
	if err := c.client.GetJSON(ctx, base, "/solr/admin/info/system?wt=json", c.cfg.Auth, nil, "solr", &sys); err != nil {
		if err2 := c.Ping(ctx); err2 != nil {
			return nil, err2
		}
		return &connectors.Metadata{Name: "solr", Version: "solr-api"}, nil
	}
	ver := strings.TrimSpace(sys.Lucene.SolrSpecVersion)
	if ver == "" {
		ver = "solr-api"
	}
	return &connectors.Metadata{Name: "solr", Version: ver}, nil
}

type coreStatus struct {
	Index struct {
		NumDocs     int64 `json:"numDocs"`
		SizeInBytes int64 `json:"sizeInBytes"`
	} `json:"index"`
}

func (c *Connector) listCores(ctx context.Context) (map[string]coreStatus, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Status map[string]coreStatus `json:"status"`
	}
	if err := c.client.GetJSON(ctx, base, "/solr/admin/cores?action=STATUS&wt=json", c.cfg.Auth, nil, "solr", &resp); err != nil {
		return nil, err
	}
	return resp.Status, nil
}

// DiscoverStructures returns Solr cores/collections.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	cores, err := c.listCores(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for name := range cores {
		if sf.AllowsObject(db, "cores", name) {
			out = append(out, connectors.Structure{Database: db, Schema: "cores", Name: name, Type: "index"})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns Solr schema fields via /solr/{core}/schema/fields?wt=json.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		var schema struct {
			Fields []struct {
				Name     string `json:"name"`
				Type     string `json:"type"`
				Required bool   `json:"required"`
			} `json:"fields"`
		}
		path := "/solr/" + url.PathEscape(s.Name) + "/schema/fields?wt=json"
		if err := c.client.GetJSON(ctx, base, path, c.cfg.Auth, nil, "solr", &schema); err != nil {
			continue
		}
		for _, f := range schema.Fields {
			out = append(out, connectors.Field{
				Database: s.Database, Schema: s.Schema, Table: s.Name,
				Name: f.Name, Type: f.Type, Nullable: !f.Required,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns document counts and index sizes per Solr core.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	cores, err := c.listCores(ctx)
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Statistic
	for name, st := range cores {
		if sf.AllowsObject(db, "cores", name) {
			out = append(out, connectors.Statistic{
				Database: db, Schema: "cores", Table: name,
				RowCount: st.Index.NumDocs, Size: st.Index.SizeInBytes,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Table < out[j].Table })
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
