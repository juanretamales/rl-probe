package rabbitmq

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

// Config holds configuration for a read-only RabbitMQ Management HTTP API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	VHost    string
	User     string
	Password string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for RabbitMQ (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only RabbitMQ connector.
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
			return "", fmt.Errorf("rabbitmq invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("rabbitmq requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 15672
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedVHost() string {
	if strings.TrimSpace(c.cfg.VHost) != "" {
		return strings.TrimSpace(c.cfg.VHost)
	}
	return "/"
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) (int, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return 0, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return 0, domain.NewError(domain.ErrQueryError, "failed to create rabbitmq request", nil)
	}
	if c.cfg.User != "" {
		req.SetBasicAuth(c.cfg.User, c.cfg.Password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, domain.NewError(domain.ErrConnectivityError, "failed to reach rabbitmq management endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, "failed to read rabbitmq response", nil)
	}
	if len(body) > maxResponseBytes {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, "rabbitmq response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return resp.StatusCode, domain.NewError(domain.ErrCredentialError, "rabbitmq authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, fmt.Sprintf("rabbitmq returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return resp.StatusCode, domain.NewError(domain.ErrQueryError, "invalid rabbitmq JSON response", nil)
		}
	}
	return resp.StatusCode, nil
}

// Connect verifies RabbitMQ Management API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks RabbitMQ /api/overview.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	_, err := c.doGetJSON(ctx, "/api/overview", &out)
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns RabbitMQ broker version.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var ov struct {
		RabbitMQVersion string `json:"rabbitmq_version"`
	}
	if _, err := c.doGetJSON(ctx, "/api/overview", &ov); err != nil {
		return nil, err
	}
	ver := ov.RabbitMQVersion
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "rabbitmq",
		Version: ver,
	}, nil
}

type queueItem struct {
	Name       string `json:"name"`
	VHost      string `json:"vhost"`
	Durable    bool   `json:"durable"`
	Type       string `json:"type"`
	Messages   int64  `json:"messages"`
	Memory     int64  `json:"memory"`
	Consumers  int    `json:"consumers"`
}

type exchangeItem struct {
	Name  string `json:"name"`
	VHost string `json:"vhost"`
	Type  string `json:"type"`
}

// DiscoverStructures returns RabbitMQ queues and non-default exchanges within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	var queues []queueItem
	if _, err := c.doGetJSON(ctx, "/api/queues", &queues); err != nil {
		return nil, err
	}
	var exchanges []exchangeItem
	if _, err := c.doGetJSON(ctx, "/api/exchanges", &exchanges); err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(queues)+len(exchanges))
	for _, q := range queues {
		if q.Name == "" || !filter.AllowsObject(q.VHost, "queues", q.Name) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: q.VHost,
			Schema:   "queues",
			Name:     q.Name,
			Type:     "queue",
		})
	}
	for _, ex := range exchanges {
		if ex.Name == "" || strings.HasPrefix(ex.Name, "amq.") || !filter.AllowsObject(ex.VHost, "exchanges", ex.Name) {
			continue
		}
		desc := ex.Type
		out = append(out, connectors.Structure{
			Database:    ex.VHost,
			Schema:      "exchanges",
			Name:        ex.Name,
			Type:        "exchange",
			Description: &desc,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Schema != out[j].Schema {
			return out[i].Schema < out[j].Schema
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// DiscoverFields returns structural attributes of queues (durable, type, consumers) without reading messages.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	var queues []queueItem
	if _, err := c.doGetJSON(ctx, "/api/queues", &queues); err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0, len(queues)*3)
	for _, q := range queues {
		if q.Name == "" || !filter.AllowsObject(q.VHost, "queues", q.Name) {
			continue
		}
		qt := q.Type
		if qt == "" {
			qt = "classic"
		}
		out = append(out,
			connectors.Field{Database: q.VHost, Schema: "queues", Table: q.Name, Name: "queue_type", Type: qt},
			connectors.Field{Database: q.VHost, Schema: "queues", Table: q.Name, Name: "durable", Type: fmt.Sprintf("%t", q.Durable)},
			connectors.Field{Database: q.VHost, Schema: "queues", Table: q.Name, Name: "consumers", Type: "int"},
		)
	}
	return out, nil
}

// DiscoverStatistics returns message counts and memory bytes per allowed RabbitMQ queue.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}

	var queues []queueItem
	if _, err := c.doGetJSON(ctx, "/api/queues", &queues); err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(queues))
	for _, q := range queues {
		if q.Name == "" || !filter.AllowsObject(q.VHost, "queues", q.Name) {
			continue
		}
		out = append(out, connectors.Statistic{
			Database: q.VHost,
			Schema:   "queues",
			Table:    q.Name,
			RowCount: q.Messages,
			Size:     q.Memory,
		})
	}
	return out, nil
}

// DiscoverUsers returns RabbitMQ users when accessible.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.HasUsers && len(filter.Users) == 0 {
		return []connectors.User{}, nil
	}
	var users []struct {
		Name string   `json:"name"`
		Tags []string `json:"tags"`
	}
	status, err := c.doGetJSON(ctx, "/api/users", &users)
	if err != nil {
		if status == http.StatusForbidden {
			return []connectors.User{}, nil
		}
		return nil, err
	}
	out := make([]connectors.User, 0, len(users))
	for _, u := range users {
		if u.Name == "" || !filter.AllowsUser(u.Name) {
			continue
		}
		out = append(out, connectors.User{
			Username:    u.Name,
			HasPassword: true,
			Permissions: u.Tags,
		})
	}
	return out, nil
}
