package dagster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
	"rl-probe/internal/domain"
)

// Config holds configuration for a read-only Dagster GraphQL API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Dagster (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Dagster connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 3000, "dagster")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "dagster"
}

func (c *Connector) graphql(ctx context.Context, query string, out any) error {
	base, err := c.baseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	payload, _ := json.Marshal(map[string]string{"query": query})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/graphql", bytes.NewReader(payload))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create dagster request", nil)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.Auth.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Auth.Token)
	} else if c.cfg.Auth.User != "" {
		req.SetBasicAuth(c.cfg.Auth.User, c.cfg.Auth.Password)
	}
	resp, err := c.client.HTTP.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach dagster endpoint", nil)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, restutil.MaxResponseBytes+1))
	if err != nil || len(raw) > restutil.MaxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "failed to read dagster response", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "dagster authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("dagster returned HTTP %d", resp.StatusCode), nil)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return domain.NewError(domain.ErrQueryError, "invalid dagster JSON response", nil)
	}
	return nil
}

// Connect verifies Dagster GraphQL API connectivity.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping queries Dagster version via GraphQL.
func (c *Connector) Ping(ctx context.Context) error {
	var out struct {
		Data struct {
			Version string `json:"version"`
		} `json:"data"`
	}
	return c.graphql(ctx, `{ version }`, &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Dagster version.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var out struct {
		Data struct {
			Version string `json:"version"`
		} `json:"data"`
	}
	if err := c.graphql(ctx, `{ version }`, &out); err != nil {
		return nil, err
	}
	ver := strings.TrimSpace(out.Data.Version)
	if ver == "" {
		ver = "dagster-graphql"
	}
	return &connectors.Metadata{Name: "dagster", Version: ver}, nil
}

// DiscoverStructures returns Dagster jobs/pipelines across repositories.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	var out struct {
		Data struct {
			RepositoriesOrError struct {
				Nodes []struct {
					Name      string `json:"name"`
					Pipelines []struct {
						Name string `json:"name"`
					} `json:"pipelines"`
				} `json:"nodes"`
			} `json:"repositoriesOrError"`
		} `json:"data"`
	}
	q := `{ repositoriesOrError { ... on RepositoryConnection { nodes { name pipelines { name } } } } }`
	if err := c.graphql(ctx, q, &out); err != nil {
		return nil, err
	}
	db := c.dbName()
	var res []connectors.Structure
	for _, repo := range out.Data.RepositoriesOrError.Nodes {
		schema := repo.Name
		if schema == "" {
			schema = "default"
		}
		for _, p := range repo.Pipelines {
			if p.Name != "" && sf.AllowsObject(db, schema, p.Name) {
				res = append(res, connectors.Structure{Database: db, Schema: schema, Name: p.Name, Type: "pipeline"})
			}
		}
	}
	sort.Slice(res, func(i, j int) bool { return res[i].Name < res[j].Name })
	return res, nil
}

// DiscoverFields returns standard pipeline metadata fields.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, s := range structs {
		out = append(out,
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "job_name", Type: "string", IsPK: true},
			connectors.Field{Database: s.Database, Schema: s.Schema, Table: s.Name, Name: "status", Type: "string", Nullable: true},
		)
	}
	return out, nil
}

// DiscoverStatistics returns placeholder statistics for Dagster pipelines.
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

// DiscoverUsers returns an empty slice (Dagster OSS does not expose user accounts).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
