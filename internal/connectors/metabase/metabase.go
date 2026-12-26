package metabase

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"
)

const (
	defaultHTTPTimeout = 30 * time.Second
	maxResponseBytes   = 16 * 1024 * 1024 // 16 MiB
)

// Config holds configuration for a read-only Metabase REST API connector.
type Config struct {
	TargetID   string
	BaseURL    string
	Host       string
	Port       int
	Database   string
	User       string
	Password   string `json:"-" yaml:"-"`
	AuthHeader string
	Token      string `json:"-" yaml:"-"`
}

// Connector implements connectors.Connector for Metabase BI (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client

	mu           sync.RWMutex
	sessionToken string
}

// NewConnector creates a new read-only Metabase connector.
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
			return "", fmt.Errorf("metabase invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("metabase requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 3000
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "metabase"
}

func (c *Connector) ensureSession(ctx context.Context) error {
	if c.cfg.Token != "" || c.cfg.User == "" || c.cfg.Password == "" {
		return nil
	}
	c.mu.RLock()
	has := c.sessionToken != ""
	c.mu.RUnlock()
	if has {
		return nil
	}

	base, err := c.resolveBaseURL()
	if err != nil {
		return domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	payload, _ := json.Marshal(map[string]string{
		"username": c.cfg.User,
		"password": c.cfg.Password,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/session", strings.NewReader(string(payload)))
	if err != nil {
		return domain.NewError(domain.ErrQueryError, "failed to create metabase session request", nil)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to reach metabase endpoint", nil)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return domain.NewError(domain.ErrCredentialError, "metabase authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return domain.NewError(domain.ErrQueryError, fmt.Sprintf("metabase session returned HTTP %d", resp.StatusCode), nil)
	}
	var res struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &res); err != nil || res.ID == "" {
		return domain.NewError(domain.ErrCredentialError, "metabase session token missing", nil)
	}
	c.mu.Lock()
	c.sessionToken = res.ID
	c.mu.Unlock()
	return nil
}

func (c *Connector) doGetJSON(ctx context.Context, path string, dst any) (int, error) {
	if err := c.ensureSession(ctx); err != nil {
		return 0, err
	}
	base, err := c.resolveBaseURL()
	if err != nil {
		return 0, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return 0, domain.NewError(domain.ErrQueryError, "failed to create metabase request", nil)
	}
	if c.cfg.Token != "" {
		hdr := strings.TrimSpace(c.cfg.AuthHeader)
		if hdr == "" {
			hdr = "X-API-Key"
		}
		req.Header.Set(hdr, c.cfg.Token)
	} else {
		c.mu.RLock()
		st := c.sessionToken
		c.mu.RUnlock()
		if st != "" {
			req.Header.Set("X-Metabase-Session", st)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, domain.NewError(domain.ErrConnectivityError, "failed to reach metabase endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, "failed to read metabase response", nil)
	}
	if len(body) > maxResponseBytes {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, "metabase response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return resp.StatusCode, domain.NewError(domain.ErrCredentialError, "metabase authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, domain.NewError(domain.ErrQueryError, fmt.Sprintf("metabase returned HTTP %d", resp.StatusCode), nil)
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			return resp.StatusCode, domain.NewError(domain.ErrQueryError, "invalid metabase JSON response", nil)
		}
	}
	return resp.StatusCode, nil
}

// Connect verifies Metabase reachability and session.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks Metabase /api/health.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	_, err := c.doGetJSON(ctx, "/api/health", &out)
	return err
}

// Close clears cached session and closes idle HTTP connections.
func (c *Connector) Close() error {
	c.mu.Lock()
	c.sessionToken = ""
	c.mu.Unlock()
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

type sessionProps struct {
	Version struct {
		Tag string `json:"tag"`
	} `json:"version"`
}

// DiscoverMetadata returns Metabase version from /api/session/properties.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	var props sessionProps
	if _, err := c.doGetJSON(ctx, "/api/session/properties", &props); err != nil {
		return nil, err
	}
	ver := props.Version.Tag
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "metabase",
		Version: ver,
	}, nil
}

type dashboardItem struct {
	ID          int    `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

type cardItem struct {
	ID             int    `json:"id"`
	Name           string `json:"name"`
	Description    string `json:"description"`
	Display        string `json:"display"`
	ResultMetadata []struct {
		Name        string `json:"name"`
		DisplayName string `json:"display_name"`
		BaseType    string `json:"base_type"`
	} `json:"result_metadata"`
}

// DiscoverStructures returns Metabase dashboards and saved cards/questions within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	var dashboards []dashboardItem
	if _, err := c.doGetJSON(ctx, "/api/dashboard", &dashboards); err != nil {
		return nil, err
	}
	var cards []cardItem
	if _, err := c.doGetJSON(ctx, "/api/card", &cards); err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(dashboards)+len(cards))
	for _, d := range dashboards {
		if d.Name == "" || !filter.AllowsObject(dbName, "dashboards", d.Name) {
			continue
		}
		var desc *string
		if s := strings.TrimSpace(d.Description); s != "" {
			desc = &s
		}
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      "dashboards",
			Name:        d.Name,
			Type:        "dashboard",
			Description: desc,
		})
	}
	for _, card := range cards {
		if card.Name == "" || !filter.AllowsObject(dbName, "cards", card.Name) {
			continue
		}
		var desc *string
		if s := strings.TrimSpace(card.Description); s != "" {
			desc = &s
		}
		out = append(out, connectors.Structure{
			Database:    dbName,
			Schema:      "cards",
			Name:        card.Name,
			Type:        "card",
			Description: desc,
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

// DiscoverFields returns result_metadata columns for saved cards within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Field{}, nil
	}

	var cards []cardItem
	if _, err := c.doGetJSON(ctx, "/api/card", &cards); err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, card := range cards {
		if card.Name == "" || !filter.AllowsObject(dbName, "cards", card.Name) {
			continue
		}
		for _, col := range card.ResultMetadata {
			if col.Name == "" {
				continue
			}
			typ := col.BaseType
			if typ == "" {
				typ = "unknown"
			}
			var desc *string
			if col.DisplayName != "" && col.DisplayName != col.Name {
				d := col.DisplayName
				desc = &d
			}
			out = append(out, connectors.Field{
				Database:    dbName,
				Schema:      "cards",
				Table:       card.Name,
				Name:        col.Name,
				Type:        typ,
				Description: desc,
				Nullable:    true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns column counts for saved cards within effectiveScope.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	var cards []cardItem
	if _, err := c.doGetJSON(ctx, "/api/card", &cards); err != nil {
		return nil, err
	}

	out := make([]connectors.Statistic, 0, len(cards))
	for _, card := range cards {
		if card.Name == "" || !filter.AllowsObject(dbName, "cards", card.Name) {
			continue
		}
		out = append(out, connectors.Statistic{
			Database: dbName,
			Schema:   "cards",
			Table:    card.Name,
			RowCount: int64(len(card.ResultMetadata)),
		})
	}
	return out, nil
}

// DiscoverUsers returns Metabase users when accessible, or empty slice if restricted.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.HasUsers && len(filter.Users) == 0 {
		return []connectors.User{}, nil
	}

	var resp struct {
		Data []struct {
			Email    string `json:"email"`
			IsActive bool   `json:"is_active"`
		} `json:"data"`
	}
	status, err := c.doGetJSON(ctx, "/api/user", &resp)
	if err != nil {
		if status == http.StatusForbidden {
			return []connectors.User{}, nil
		}
		return nil, err
	}
	out := make([]connectors.User, 0, len(resp.Data))
	for _, u := range resp.Data {
		if u.Email == "" || !filter.AllowsUser(u.Email) {
			continue
		}
		out = append(out, connectors.User{
			Username:    u.Email,
			IsLocked:    !u.IsActive,
			HasPassword: true,
			Permissions: []string{},
		})
	}
	return out, nil
}
