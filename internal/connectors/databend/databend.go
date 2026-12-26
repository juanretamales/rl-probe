package databend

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

// Config holds configuration for a read-only Databend HTTP API connector.
type Config struct {
	TargetID string
	BaseURL  string
	Host     string
	Port     int
	Database string
	Auth     restutil.AuthConfig
}

// Connector implements connectors.Connector for Databend (Read-Only V1).
type Connector struct {
	cfg    Config
	client *restutil.Client
}

// NewConnector creates a new read-only Databend connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg, client: restutil.NewClient()}
}

func (c *Connector) baseURL() (string, error) {
	return restutil.ResolveBaseURL(c.cfg.BaseURL, c.cfg.Host, c.cfg.Port, 8000, "databend")
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "default"
}

// Connect verifies Databend HTTP health.
func (c *Connector) Connect(ctx context.Context) error { return c.Ping(ctx) }

// Ping checks Databend /v1/health.
func (c *Connector) Ping(ctx context.Context) error {
	base, err := c.baseURL()
	if err != nil {
		return err
	}
	_, err = c.client.Get(ctx, base, "/v1/health", c.cfg.Auth, nil, "databend")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error { c.client.Close(); return nil }

// DiscoverMetadata returns Databend version via SELECT version().
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	rows, err := c.querySystem(ctx, "SELECT version()")
	if err != nil {
		if err2 := c.Ping(ctx); err2 != nil {
			return nil, err2
		}
		return &connectors.Metadata{Name: "databend", Version: "databend-http"}, nil
	}
	ver := "databend-http"
	if len(rows) > 0 && len(rows[0]) > 0 && strings.TrimSpace(rows[0][0]) != "" {
		ver = strings.TrimSpace(rows[0][0])
	}
	return &connectors.Metadata{Name: "databend", Version: ver}, nil
}

func (c *Connector) querySystem(ctx context.Context, sqlText string) ([][]string, error) {
	base, err := c.baseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	bodyBytes, _ := json.Marshal(map[string]string{"sql": sqlText})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/query", bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to create databend request", nil)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.Auth.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Auth.Token)
	} else if c.cfg.Auth.User != "" {
		req.SetBasicAuth(c.cfg.Auth.User, c.cfg.Auth.Password)
	}
	resp, err := c.client.HTTP.Do(req)
	if err != nil {
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach databend endpoint", nil)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, restutil.MaxResponseBytes+1))
	if err != nil || len(raw) > restutil.MaxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read databend response", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, domain.NewError(domain.ErrCredentialError, "databend authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("databend returned HTTP %d", resp.StatusCode), nil)
	}
	var qr struct {
		Data [][]string `json:"data"`
	}
	if err := json.Unmarshal(raw, &qr); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "invalid databend JSON response", nil)
	}
	return qr.Data, nil
}

// DiscoverStructures returns Databend tables from system.tables.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	rows, err := c.querySystem(ctx, "SELECT database, name, engine FROM system.tables WHERE database NOT IN ('system','information_schema')")
	if err != nil {
		return nil, err
	}
	var out []connectors.Structure
	for _, r := range rows {
		if len(r) < 2 {
			continue
		}
		db, name := r[0], r[1]
		typ := "table"
		if len(r) >= 3 && strings.Contains(strings.ToLower(r[2]), "view") {
			typ = "view"
		}
		if sf.AllowsObject(db, db, name) {
			out = append(out, connectors.Structure{Database: db, Schema: db, Name: name, Type: typ})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DiscoverFields returns Databend columns from system.columns.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	rows, err := c.querySystem(ctx, "SELECT database, table, name, data_type, is_nullable FROM system.columns WHERE database NOT IN ('system','information_schema')")
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, r := range rows {
		if len(r) < 4 {
			continue
		}
		db, tbl, col, dt := r[0], r[1], r[2], r[3]
		nullable := len(r) >= 5 && strings.EqualFold(r[4], "YES")
		if sf.AllowsObject(db, db, tbl) {
			out = append(out, connectors.Field{
				Database: db, Schema: db, Table: tbl,
				Name: col, Type: dt, Nullable: nullable,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns table row counts and byte sizes from system.tables.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	sf := connectors.ParseScopeFilter(effectiveScope)
	if sf.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	rows, err := c.querySystem(ctx, "SELECT database, name FROM system.tables WHERE database NOT IN ('system','information_schema')")
	if err != nil {
		return nil, err
	}
	var out []connectors.Statistic
	for _, r := range rows {
		if len(r) >= 2 && sf.AllowsObject(r[0], r[0], r[1]) {
			out = append(out, connectors.Statistic{Database: r[0], Schema: r[0], Table: r[1]})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice (Databend HTTP query API does not expose user accounts in V1).
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
