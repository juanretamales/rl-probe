package nats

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

// Config holds configuration for a read-only NATS JetStream monitoring connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
}

// Connector implements connectors.Connector for NATS / JetStream HTTP monitoring (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only NATS JetStream connector.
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
			return "", fmt.Errorf("nats invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("nats requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 8222
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "nats"
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) error {
	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create nats request", nil)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach nats monitoring endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to read nats response", nil)
	}
	if len(body) > maxResponseBytes {
		return domain.NewError(domain.ErrQueryError, "nats response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("nats returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return domain.NewError(domain.ErrQueryError, "invalid nats JSON response", nil)
		}
	}
	return nil
}

// Connect verifies NATS monitoring connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks NATS /healthz.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return c.doGetJSON(ctx, "/healthz", &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns NATS server version from /varz.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var varz struct {
		Version string `json:"version"`
	}
	if err := c.doGetJSON(ctx, "/varz", &varz); err != nil {
		return nil, err
	}
	ver := varz.Version
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "nats",
		Version: ver,
	}, nil
}

type streamDetail struct {
	Name   string `json:"name"`
	Config struct {
		Subjects []string `json:"subjects"`
		Storage  string   `json:"storage"`
	} `json:"config"`
	State struct {
		Messages uint64 `json:"messages"`
		Bytes    uint64 `json:"bytes"`
	} `json:"state"`
}

type jszResp struct {
	AccountDetails []struct {
		Name         string         `json:"name"`
		Streams      []streamDetail `json:"streams"`
		StreamDetail []streamDetail `json:"stream_detail"`
	} `json:"account_details"`
}

func (c *Connector) loadStreams(ctx context.Context) (jszResp, error) {
	var resp jszResp
	err := c.doGetJSON(ctx, "/jsz?accounts=true&streams=true&config=true", &resp)
	return resp, err
}

// DiscoverStructures returns JetStream streams across accounts within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	js, err := c.loadStreams(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0)
	for _, acct := range js.AccountDetails {
		allStreams := append(acct.Streams, acct.StreamDetail...)
		for _, st := range allStreams {
			if st.Name == "" || !filter.AllowsObject(dbName, "streams", st.Name) {
				continue
			}
			out = append(out, connectors.Structure{
				Database: dbName,
				Schema:   "streams",
				Name:     st.Name,
				Type:     "stream",
			})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns subjects and storage type for each allowed JetStream stream.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	js, err := c.loadStreams(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, acct := range js.AccountDetails {
		allStreams := append(acct.Streams, acct.StreamDetail...)
		for _, st := range allStreams {
			if st.Name == "" || !filter.AllowsObject(dbName, "streams", st.Name) {
				continue
			}
			for _, subj := range st.Config.Subjects {
				out = append(out, connectors.Field{
					Database: dbName,
					Schema:   "streams",
					Table:    st.Name,
					Name:     "subject:" + subj,
					Type:     "subject",
				})
			}
		}
	}
	return out, nil
}

// DiscoverStatistics returns message counts and byte sizes per allowed JetStream stream.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	js, err := c.loadStreams(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0)
	for _, acct := range js.AccountDetails {
		allStreams := append(acct.Streams, acct.StreamDetail...)
		for _, st := range allStreams {
			if st.Name == "" || !filter.AllowsObject(dbName, "streams", st.Name) {
				continue
			}
			out = append(out, connectors.Statistic{
				Database: dbName,
				Schema:   "streams",
				Table:    st.Name,
				RowCount: int64(st.State.Messages),
				Size:     int64(st.State.Bytes),
			})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
