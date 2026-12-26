package prometheus

import (
	"bufio"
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

// Config holds configuration for a read-only Prometheus Server or Prometheus Exporter connector.
type Config struct {
	TargetID   string
	Mode       string // "prometheus" (default) or "exporter" / "prometheus_exporter"
	BaseURL    string
	Host       string
	Port       int
	Database   string
	User       string
	Password   string `json:"-" yaml:"-"`
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Prometheus and Prometheus Exporters (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Prometheus / Exporter connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: defaultHTTPTimeout},
	}
}

func (c *Connector) isExporter() bool {
	m := strings.ToLower(strings.TrimSpace(c.cfg.Mode))
	return m == "exporter" || m == "prometheus_exporter"
}

func (c *Connector) resolveBaseURL() (string, error) {
	if strings.TrimSpace(c.cfg.BaseURL) != "" {
		u, err := url.Parse(strings.TrimSpace(c.cfg.BaseURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("prometheus invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("prometheus requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		if c.isExporter() {
			port = 9100
		} else {
			port = 9090
		}
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	if c.isExporter() {
		return "exporter"
	}
	return "prometheus"
}

func (c *Connector) doGetBytes(ctx context.Context, path string) ([]byte, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to create prometheus request", nil)
	}
	if c.cfg.Token != "" {
		hdr := strings.TrimSpace(c.cfg.AuthHeader)
		if hdr == "" {
			req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
		} else {
			req.Header.Set(hdr, c.cfg.Token)
		}
	} else if c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach prometheus endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read prometheus response", nil)
	}
	if len(body) > maxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "prometheus response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, domain.NewError(domain.ErrCredentialError, "prometheus authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("prometheus returned HTTP %d", resp.StatusCode), nil)
	}
	return body, nil
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	raw, err := c.doGetBytes(ctx, path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return domain.NewError(domain.ErrQueryError, "invalid prometheus JSON response", nil)
	}
	return nil
}

// Connect verifies Prometheus or Exporter connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks /-/ready (Prometheus) or /metrics (Exporter).
func (c *Connector) Ping(ctx context.Context) error {
	if c.isExporter() {
		_, err := c.doGetBytes(ctx, "/metrics")
		return err
	}
	_, err := c.doGetBytes(ctx, "/-/ready")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Prometheus buildinfo version or exporter protocol metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if c.isExporter() {
		if err := c.Ping(ctx); err != nil {
			return nil, err
		}
		return &connectors.Metadata{
			Name:    "prometheus_exporter",
			Version: "openmetrics",
		}, nil
	}
	var buildResp struct {
		Data struct {
			Version string `json:"version"`
		} `json:"data"`
	}
	if err := c.doGetJSON(ctx, "/api/v1/status/buildinfo", &buildResp); err != nil {
		return nil, err
	}
	ver := buildResp.Data.Version
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "prometheus",
		Version: ver,
	}, nil
}

type metricDef struct {
	Name string
	Type string
	Help string
}

func metricPrefix(name string) string {
	if idx := strings.Index(name, "_"); idx > 0 {
		return name[:idx]
	}
	return "default"
}

func (c *Connector) loadMetrics(ctx context.Context) (map[string][]metricDef, []string, error) {
	families := make(map[string][]metricDef)
	jobs := make([]string, 0)

	if c.isExporter() {
		raw, err := c.doGetBytes(ctx, "/metrics")
		if err != nil {
			return nil, nil, err
		}
		helps := make(map[string]string)
		types := make(map[string]string)
		seen := make(map[string]bool)

		scanner := bufio.NewScanner(strings.NewReader(string(raw)))
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			if strings.HasPrefix(line, "# HELP ") {
				parts := strings.SplitN(strings.TrimPrefix(line, "# HELP "), " ", 2)
				if len(parts) == 2 {
					helps[parts[0]] = parts[1]
				}
				continue
			}
			if strings.HasPrefix(line, "# TYPE ") {
				parts := strings.SplitN(strings.TrimPrefix(line, "# TYPE "), " ", 2)
				if len(parts) == 2 {
					types[parts[0]] = parts[1]
				}
				continue
			}
			if strings.HasPrefix(line, "#") {
				continue
			}
			metricName := line
			if idx := strings.IndexAny(line, "{ \t"); idx > 0 {
				metricName = line[:idx]
			}
			if metricName == "" || seen[metricName] {
				continue
			}
			seen[metricName] = true
			mt := types[metricName]
			if mt == "" {
				mt = "untyped"
			}
			pref := metricPrefix(metricName)
			families[pref] = append(families[pref], metricDef{
				Name: metricName,
				Type: mt,
				Help: helps[metricName],
			})
		}
		return families, jobs, nil
	}

	// Prometheus Server: /api/v1/metadata + /api/v1/targets
	var metaResp struct {
		Data map[string][]struct {
			Type string `json:"type"`
			Help string `json:"help"`
		} `json:"data"`
	}
	if err := c.doGetJSON(ctx, "/api/v1/metadata", &metaResp); err != nil {
		return nil, nil, err
	}
	for name, defs := range metaResp.Data {
		mt, help := "untyped", ""
		if len(defs) > 0 {
			if defs[0].Type != "" {
				mt = defs[0].Type
			}
			help = defs[0].Help
		}
		pref := metricPrefix(name)
		families[pref] = append(families[pref], metricDef{
			Name: name,
			Type: mt,
			Help: help,
		})
	}

	var targetsResp struct {
		Data struct {
			ActiveTargets []struct {
				Labels map[string]string `json:"labels"`
			} `json:"activeTargets"`
		} `json:"data"`
	}
	if err := c.doGetJSON(ctx, "/api/v1/targets?state=active", &targetsResp); err == nil {
		jobSet := make(map[string]bool)
		for _, at := range targetsResp.Data.ActiveTargets {
			if j := at.Labels["job"]; j != "" && !jobSet[j] {
				jobSet[j] = true
				jobs = append(jobs, j)
			}
		}
		sort.Strings(jobs)
	}
	return families, jobs, nil
}

// DiscoverStructures returns metric families (grouped by prefix) and active scrape jobs.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	families, jobs, err := c.loadMetrics(ctx)
	if err != nil {
		return nil, err
	}

	prefixes := make([]string, 0, len(families))
	for p := range families {
		prefixes = append(prefixes, p)
	}
	sort.Strings(prefixes)

	out := make([]connectors.Structure, 0, len(prefixes)+len(jobs))
	for _, p := range prefixes {
		if !filter.AllowsObject(dbName, "metrics", p) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "metrics",
			Name:     p,
			Type:     "metric_family",
		})
	}
	for _, j := range jobs {
		if !filter.AllowsObject(dbName, "targets", j) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "targets",
			Name:     j,
			Type:     "scrape_job",
		})
	}
	return out, nil
}

// DiscoverFields returns individual metrics within each allowed metric_family.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	families, _, err := c.loadMetrics(ctx)
	if err != nil {
		return nil, err
	}

	prefixes := make([]string, 0, len(families))
	for p := range families {
		prefixes = append(prefixes, p)
	}
	sort.Strings(prefixes)

	out := make([]connectors.Field, 0)
	for _, p := range prefixes {
		if !filter.AllowsObject(dbName, "metrics", p) {
			continue
		}
		defs := families[p]
		sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
		for _, m := range defs {
			var desc *string
			if m.Help != "" {
				h := m.Help
				desc = &h
			}
			out = append(out, connectors.Field{
				Database:    dbName,
				Schema:      "metrics",
				Table:       p,
				Name:        m.Name,
				Type:        m.Type,
				Description: desc,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns metric counts per allowed metric_family.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	families, _, err := c.loadMetrics(ctx)
	if err != nil {
		return nil, err
	}

	prefixes := make([]string, 0, len(families))
	for p := range families {
		prefixes = append(prefixes, p)
	}
	sort.Strings(prefixes)

	out := make([]connectors.Statistic, 0, len(prefixes))
	for _, p := range prefixes {
		if !filter.AllowsObject(dbName, "metrics", p) {
			continue
		}
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   "metrics",
			Table:    p,
			RowCount: int64(len(families[p])),
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
