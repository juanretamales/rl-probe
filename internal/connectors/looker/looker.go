package looker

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

// Config holds configuration for a read-only Google Looker API 4.0 connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Database string
	Token    string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Google Looker (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Looker connector.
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
			return "", fmt.Errorf("looker invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	host := strings.TrimSpace(c.cfg.Host)
	if host == "" {
		return "", fmt.Errorf("looker requires host or spec_url")
	}
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	return strings.TrimRight(host, "/"), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "looker"
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create looker request", nil)
	}
	if c.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach looker endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read looker response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "looker response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "looker authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("looker returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid looker JSON response", nil)
		}
	}
	return nil
}

// Connect verifies Looker API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks /api/4.0/versions.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doGetJSON(ctx, "/api/4.0/versions", &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Looker release version.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var resp struct {
		LookerReleaseVersion string `json:"looker_release_version"`
	}
	if err := c.doGetJSON(ctx, "/api/4.0/versions", &resp); err != nil {
		return nil, err
	}
	ver := resp.LookerReleaseVersion
	if ver == "" {
		ver = "4.0"
	}
	return &connectors.Metadata{
		Name:    "looker",
		Version: ver,
	}, nil
}

type lookmlModel struct {
	Name     string `json:"name"`
	Explores []struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	} `json:"explores"`
}

type exploreDetail struct {
	Fields struct {
		Dimensions []struct {
			Name        string `json:"name"`
			Type        string `json:"type"`
			Description string `json:"description"`
		} `json:"dimensions"`
		Measures []struct {
			Name        string `json:"name"`
			Type        string `json:"type"`
			Description string `json:"description"`
		} `json:"measures"`
	} `json:"fields"`
}

// DiscoverStructures returns LookML explores (grouped by model) and dashboards within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	var models []lookmlModel
	if err := c.doGetJSON(ctx, "/api/4.0/lookml_models", &models); err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0)
	for _, m := range models {
		for _, exp := range m.Explores {
			if exp.Name == "" || !filter.AllowsObject(dbName, m.Name, exp.Name) {
				continue
			}
			var desc *string
			if s := strings.TrimSpace(exp.Description); s != "" {
				desc = &s
			}
			out = append(out, connectors.Structure{
				Database:    dbName,
				Schema:      m.Name,
				Name:        exp.Name,
				Type:        "explore",
				Description: desc,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Schema != out[j].Schema {
			return out[i].Schema < out[j].Schema
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// DiscoverFields extracts dimensions and measures from allowed LookML explores.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, st := range structs {
		var detail exploreDetail
		path := fmt.Sprintf("/api/4.0/lookml_models/%s/explores/%s",
			url.PathEscape(st.Schema), url.PathEscape(st.Name))
		if err := c.doGetJSON(ctx, path, &detail); err != nil {
			return nil, err
		}
		for _, dim := range detail.Fields.Dimensions {
			var desc *string
			if s := strings.TrimSpace(dim.Description); s != "" {
				desc = &s
			}
			out = append(out, connectors.Field{
				Database:    st.Database,
				Schema:      st.Schema,
				Table:       st.Name,
				Name:        dim.Name,
				Type:        dim.Type,
				Description: desc,
				Nullable:    true,
			})
		}
		for _, ms := range detail.Fields.Measures {
			var desc *string
			if s := strings.TrimSpace(ms.Description); s != "" {
				desc = &s
			}
			out = append(out, connectors.Field{
				Database:    st.Database,
				Schema:      st.Schema,
				Table:       st.Name,
				Name:        ms.Name,
				Type:        ms.Type,
				Description: desc,
				Nullable:    true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns explore entries for allowed LookML models.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structs))
	for _, st := range structs {
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
