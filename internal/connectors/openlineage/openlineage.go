package openlineage

import (
	"context"
	"net/url"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config holds configuration for a read-only OpenLineage / Marquez REST API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for OpenLineage / Marquez (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only OpenLineage connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 5000, "openlineage")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "openlineage"
}

// Connect verifies Marquez/OpenLineage API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks /api/v1/namespaces.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/api/v1/namespaces", c.cfg.Auth, nil, "openlineage")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns OpenLineage metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{Name: "openlineage", Version: "marquez-v1"}, nil
}

func (c *Connector) listNamespaces(ctx context.Context) ([]string, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	var resp struct {
		Namespaces []struct {
			Name string `json:"name"`
		} `json:"namespaces"`
	}
	if err := c.client.GetJSON(ctx, base, "/api/v1/namespaces", c.cfg.Auth, nil, "openlineage", &resp); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(resp.Namespaces))
	for _, ns := range resp.Namespaces {
		if ns.Name != "" {
			out = append(out, ns.Name)
		}
	}
	sort.Strings(out)
	return out, nil
}

type olDataset struct {
	Name   string `json:"name"`
	Fields []struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"fields"`
}

// DiscoverStructures returns OpenLineage datasets across namespaces.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	nss, err := c.listNamespaces(ctx)
	if err != nil {
		return nil, err
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Structure
	for _, ns := range nss {
		var dsResp struct {
			Datasets []olDataset `json:"datasets"`
		}
		path := "/api/v1/namespaces/" + url.PathEscape(ns) + "/datasets"
		if err := c.client.GetJSON(ctx, base, path, c.cfg.Auth, nil, "openlineage", &dsResp); err != nil {
			continue
		}
		for _, ds := range dsResp.Datasets {
			if ds.Name != "" && sf.AllowsObject(db, ns, ds.Name) {
				out = append(out, connectors.Structure{Database: db, Schema: ns, Name: ds.Name, Type: "dataset"})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns OpenLineage dataset fields.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	nss, err := c.listNamespaces(ctx)
	if err != nil {
		return nil, err
	}
	base, err := c.baseURL()
	if err != nil {
		return nil, err
	}
	db := c.dbName()
	var out []connectors.Field
	for _, ns := range nss {
		var dsResp struct {
			Datasets []olDataset `json:"datasets"`
		}
		path := "/api/v1/namespaces/" + url.PathEscape(ns) + "/datasets"
		if err := c.client.GetJSON(ctx, base, path, c.cfg.Auth, nil, "openlineage", &dsResp); err != nil {
			continue
		}
		for _, ds := range dsResp.Datasets {
			if ds.Name == "" || !sf.AllowsObject(db, ns, ds.Name) {
				continue
			}
			for _, f := range ds.Fields {
				out = append(out, connectors.Field{
					Database: db, Schema: ns, Table: ds.Name,
					Name: f.Name, Type: f.Type, Nullable: true,
				})
			}
		}
	}
	return out, nil
}

// DiscoverStatistics returns placeholder statistics for OpenLineage datasets.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, s := range structs {
		out = append(out, connectors.Statistic{Database: s.Database, Schema: s.Schema, Table: s.Name})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
