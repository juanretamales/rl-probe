package celery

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

// Config holds configuration for a read-only Celery (Flower REST API) connector.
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

// Connector implements connectors.Connector for Celery via Flower REST API (Read-Only V1).
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new read-only Celery/Flower connector.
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
			return "", fmt.Errorf("celery invalid base_url")
		}
		return strings.TrimRight(u.String(), "/"), nil
	}
	if strings.TrimSpace(c.cfg.Host) == "" {
		return "", fmt.Errorf("celery requires host or spec_url")
	}
	port := c.cfg.Port
	if port <= 0 {
		port = 5555
	}
	return fmt.Sprintf("http://%s:%d", strings.TrimSpace(c.cfg.Host), port), nil
}

func (c *Connector) normalizedDatabase() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return "celery"
}

func (c *Connector) doGet(ctx context.Context, path string) ([]byte, error) {
	base, err := c.resolveBaseURL()
	if err != nil {
		return nil, domain.NewError(domain.ErrConfigurationError, err.Error(), nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to create celery request", nil)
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
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to reach celery flower endpoint", nil)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to read celery flower response", nil)
	}
	if len(body) > maxResponseBytes {
		return nil, domain.NewError(domain.ErrQueryError, "celery response exceeds maximum allowed size", nil)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, domain.NewError(domain.ErrCredentialError, "celery flower authentication failed", nil)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("celery flower returned HTTP %d", resp.StatusCode), nil)
	}
	return body, nil
}

// Connect verifies Flower API connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping checks Flower /api/workers?refresh=0.
func (c *Connector) Ping(ctx context.Context) error {
	_, err := c.doGet(ctx, "/api/workers")
	return err
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Celery/Flower metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "celery",
		Version: "flower-api",
	}, nil
}

type workerInfo struct {
	Status       bool     `json:"status"`
	Registered   []string `json:"registered"`
	ActiveQueues []struct {
		Name string `json:"name"`
	} `json:"active_queues"`
	Stats struct {
		Total map[string]int64 `json:"total"`
	} `json:"stats"`
}

func (c *Connector) fetchWorkers(ctx context.Context) (map[string]workerInfo, error) {
	raw, err := c.doGet(ctx, "/api/workers")
	if err != nil {
		return nil, err
	}
	var workers map[string]workerInfo
	if err := json.Unmarshal(raw, &workers); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "invalid celery flower workers JSON", nil)
	}
	return workers, nil
}

// DiscoverStructures returns Celery workers, registered tasks, and active queues within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Structure{}, nil
	}

	workers, err := c.fetchWorkers(ctx)
	if err != nil {
		return nil, err
	}

	taskSet := make(map[string]bool)
	queueSet := make(map[string]bool)
	workerNames := make([]string, 0, len(workers))
	for wName, wi := range workers {
		workerNames = append(workerNames, wName)
		for _, t := range wi.Registered {
			if t != "" && !strings.HasPrefix(t, "celery.") {
				taskSet[t] = true
			}
		}
		for _, q := range wi.ActiveQueues {
			if q.Name != "" {
				queueSet[q.Name] = true
			}
		}
	}
	sort.Strings(workerNames)

	out := make([]connectors.Structure, 0, len(workerNames)+len(taskSet)+len(queueSet))
	for _, wn := range workerNames {
		if !filter.AllowsObject(dbName, "workers", wn) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "workers",
			Name:     wn,
			Type:     "worker",
		})
	}

	tasks := make([]string, 0, len(taskSet))
	for t := range taskSet {
		tasks = append(tasks, t)
	}
	sort.Strings(tasks)
	for _, t := range tasks {
		if !filter.AllowsObject(dbName, "tasks", t) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "tasks",
			Name:     t,
			Type:     "celery_task",
		})
	}

	queues := make([]string, 0, len(queueSet))
	for q := range queueSet {
		queues = append(queues, q)
	}
	sort.Strings(queues)
	for _, q := range queues {
		if !filter.AllowsObject(dbName, "queues", q) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: dbName,
			Schema:   "queues",
			Name:     q,
			Type:     "queue",
		})
	}
	return out, nil
}

// DiscoverFields returns structural attributes for workers and tasks within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0)
	for _, st := range structs {
		switch st.Type {
		case "worker":
			out = append(out,
				connectors.Field{Database: st.Database, Schema: st.Schema, Table: st.Name, Name: "status", Type: "bool"},
				connectors.Field{Database: st.Database, Schema: st.Schema, Table: st.Name, Name: "registered_tasks", Type: "int"},
			)
		case "celery_task":
			out = append(out,
				connectors.Field{Database: st.Database, Schema: st.Schema, Table: st.Name, Name: "task_id", Type: "uuid", IsPK: true},
				connectors.Field{Database: st.Database, Schema: st.Schema, Table: st.Name, Name: "state", Type: "string"},
				connectors.Field{Database: st.Database, Schema: st.Schema, Table: st.Name, Name: "runtime", Type: "float64", Nullable: true},
			)
		case "queue":
			out = append(out,
				connectors.Field{Database: st.Database, Schema: st.Schema, Table: st.Name, Name: "queue_name", Type: "string", IsPK: true},
			)
		}
	}
	return out, nil
}

// DiscoverStatistics returns processed task counts per worker and registered task within effectiveScope.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	dbName := c.normalizedDatabase()
	if !filter.AllowsDatabase(dbName) {
		return []connectors.Statistic{}, nil
	}

	workers, err := c.fetchWorkers(ctx)
	if err != nil {
		return nil, err
	}

	taskTotals := make(map[string]int64)
	workerNames := make([]string, 0, len(workers))
	for wName := range workers {
		workerNames = append(workerNames, wName)
	}
	sort.Strings(workerNames)

	out := make([]connectors.Statistic, 0)
	for _, wn := range workerNames {
		wi := workers[wn]
		var sum int64
		for tName, cnt := range wi.Stats.Total {
			sum += cnt
			if !strings.HasPrefix(tName, "celery.") {
				taskTotals[tName] += cnt
			}
		}
		if filter.AllowsObject(dbName, "workers", wn) {
			out = append(out, connectors.Statistic{
				Database: dbName,
				Schema:   "workers",
				Table:    wn,
				RowCount: sum,
			})
		}
	}

	tNames := make([]string, 0, len(taskTotals))
	for t := range taskTotals {
		tNames = append(tNames, t)
	}
	sort.Strings(tNames)
	for _, t := range tNames {
		if filter.AllowsObject(dbName, "tasks", t) {
			out = append(out, connectors.Statistic{
				Database: dbName,
				Schema:   "tasks",
				Table:    t,
				RowCount: taskTotals[t],
			})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
