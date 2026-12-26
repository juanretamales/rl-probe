package cassandra

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"

	"github.com/gocql/gocql"
)

const defaultConnectTimeout = 10 * time.Second

// Config holds configuration for a read-only Apache Cassandra / ScyllaDB connector.
type Config struct {
	TargetID string
	Host     string
	Port     int
	Keyspace string
	User     string
	Password string `json:"-" yaml:"-"`
}

type tableRow struct {
	Keyspace string
	Name     string
	Type     string
	Comment  string
}

type columnRow struct {
	Keyspace string
	Table    string
	Name     string
	Type     string
	Kind     string
}

type statRow struct {
	Keyspace string
	Table    string
	Count    int64
}

type cqlClient interface {
	Connect(ctx context.Context) error
	Ping(ctx context.Context) error
	Close() error
	ReleaseVersion(ctx context.Context) (string, error)
	TablesAndViews(ctx context.Context) ([]tableRow, error)
	Columns(ctx context.Context) ([]columnRow, error)
	SizeEstimates(ctx context.Context) ([]statRow, error)
}

type gocqlClient struct {
	cfg     Config
	mu      sync.Mutex
	session *gocql.Session
}

func (g *gocqlClient) ensureSession(ctx context.Context) (*gocql.Session, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.session != nil && !g.session.Closed() {
		return g.session, nil
	}
	host := strings.TrimSpace(g.cfg.Host)
	if host == "" {
		return nil, domain.NewError(domain.ErrConfigurationError, "cassandra host is required", nil)
	}
	port := g.cfg.Port
	if port <= 0 {
		port = 9042
	}
	cluster := gocql.NewCluster(host)
	cluster.Port = port
	cluster.Timeout = defaultConnectTimeout
	cluster.ConnectTimeout = defaultConnectTimeout
	if g.cfg.User != "" {
		cluster.Authenticator = gocql.PasswordAuthenticator{
			Username: g.cfg.User,
			Password: g.cfg.Password,
		}
	}
	sess, err := cluster.CreateSession()
	if err != nil {
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "auth") || strings.Contains(msg, "credentials") {
			return nil, domain.NewError(domain.ErrCredentialError, "cassandra authentication failed", nil)
		}
		return nil, domain.NewError(domain.ErrConnectivityError, "failed to connect to cassandra cluster", nil)
	}
	g.session = sess
	return g.session, nil
}

func (g *gocqlClient) Connect(ctx context.Context) error {
	_, err := g.ensureSession(ctx)
	return err
}

func (g *gocqlClient) Ping(ctx context.Context) error {
	_, err := g.ReleaseVersion(ctx)
	return err
}

func (g *gocqlClient) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.session != nil {
		g.session.Close()
		g.session = nil
	}
	return nil
}

func (g *gocqlClient) ReleaseVersion(ctx context.Context) (string, error) {
	sess, err := g.ensureSession(ctx)
	if err != nil {
		return "", err
	}
	var ver string
	if err := sess.Query("SELECT release_version FROM system.local").WithContext(ctx).Scan(&ver); err != nil {
		return "", domain.NewError(domain.ErrQueryError, "failed to query cassandra version", nil)
	}
	return ver, nil
}

func isSystemKeyspace(ks string) bool {
	switch strings.ToLower(ks) {
	case "system", "system_schema", "system_auth", "system_distributed", "system_traces", "system_views", "system_virtual_schema":
		return true
	default:
		return false
	}
}

func (g *gocqlClient) TablesAndViews(ctx context.Context) ([]tableRow, error) {
	sess, err := g.ensureSession(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]tableRow, 0)

	iter := sess.Query("SELECT keyspace_name, table_name, comment FROM system_schema.tables").WithContext(ctx).Iter()
	var ks, name, comment string
	for iter.Scan(&ks, &name, &comment) {
		if isSystemKeyspace(ks) {
			continue
		}
		out = append(out, tableRow{Keyspace: ks, Name: name, Type: "table", Comment: comment})
	}
	if err := iter.Close(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query cassandra tables", nil)
	}

	vIter := sess.Query("SELECT keyspace_name, view_name, comment FROM system_schema.views").WithContext(ctx).Iter()
	for vIter.Scan(&ks, &name, &comment) {
		if isSystemKeyspace(ks) {
			continue
		}
		out = append(out, tableRow{Keyspace: ks, Name: name, Type: "view", Comment: comment})
	}
	_ = vIter.Close()

	sort.Slice(out, func(i, j int) bool {
		if out[i].Keyspace != out[j].Keyspace {
			return out[i].Keyspace < out[j].Keyspace
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

func (g *gocqlClient) Columns(ctx context.Context) ([]columnRow, error) {
	sess, err := g.ensureSession(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]columnRow, 0)
	iter := sess.Query("SELECT keyspace_name, table_name, column_name, type, kind FROM system_schema.columns").WithContext(ctx).Iter()
	var ks, tbl, col, typ, kind string
	for iter.Scan(&ks, &tbl, &col, &typ, &kind) {
		if isSystemKeyspace(ks) {
			continue
		}
		out = append(out, columnRow{Keyspace: ks, Table: tbl, Name: col, Type: typ, Kind: kind})
	}
	if err := iter.Close(); err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to query cassandra columns", nil)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Keyspace != out[j].Keyspace {
			return out[i].Keyspace < out[j].Keyspace
		}
		if out[i].Table != out[j].Table {
			return out[i].Table < out[j].Table
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

func (g *gocqlClient) SizeEstimates(ctx context.Context) ([]statRow, error) {
	sess, err := g.ensureSession(ctx)
	if err != nil {
		return nil, err
	}
	counts := make(map[string]int64)
	iter := sess.Query("SELECT keyspace_name, table_name, partitions_count FROM system.size_estimates").WithContext(ctx).Iter()
	var ks, tbl string
	var parts int64
	for iter.Scan(&ks, &tbl, &parts) {
		if isSystemKeyspace(ks) {
			continue
		}
		counts[ks+"."+tbl] += parts
	}
	_ = iter.Close()

	out := make([]statRow, 0, len(counts))
	for k, v := range counts {
		parts := strings.SplitN(k, ".", 2)
		if len(parts) == 2 {
			out = append(out, statRow{Keyspace: parts[0], Table: parts[1], Count: v})
		}
	}
	return out, nil
}

// Connector implements connectors.Connector for Apache Cassandra (Read-Only V1).
type Connector struct {
	cfg    Config
	client cqlClient
}

// NewConnector creates a new read-only Cassandra connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{
		cfg:    cfg,
		client: &gocqlClient{cfg: cfg},
	}
}

// Connect establishes a session with Cassandra.
func (c *Connector) Connect(ctx context.Context) error {
	return c.client.Connect(ctx)
}

// Ping verifies Cassandra cluster reachability.
func (c *Connector) Ping(ctx context.Context) error {
	return c.client.Ping(ctx)
}

// Close closes the underlying Cassandra session.
func (c *Connector) Close() error {
	return c.client.Close()
}

// DiscoverMetadata returns Cassandra release_version.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	ver, err := c.client.ReleaseVersion(ctx)
	if err != nil {
		return nil, err
	}
	if ver == "" {
		ver = "unknown"
	}
	return &connectors.Metadata{
		Name:    "cassandra",
		Version: ver,
	}, nil
}

// DiscoverStructures returns tables and materialized views from system_schema within effectiveScope.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}

	rows, err := c.client.TablesAndViews(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Structure, 0, len(rows))
	for _, r := range rows {
		if c.cfg.Keyspace != "" && !strings.EqualFold(r.Keyspace, c.cfg.Keyspace) {
			continue
		}
		if !filter.AllowsObject(r.Keyspace, r.Keyspace, r.Name) {
			continue
		}
		var desc *string
		if d := strings.TrimSpace(r.Comment); d != "" {
			desc = &d
		}
		out = append(out, connectors.Structure{
			Database:    r.Keyspace,
			Schema:      r.Keyspace,
			Name:        r.Name,
			Type:        r.Type,
			Description: desc,
		})
	}
	return out, nil
}

// DiscoverFields returns column definitions from system_schema.columns within effectiveScope.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	if filter.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}

	rows, err := c.client.Columns(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]connectors.Field, 0, len(rows))
	for _, r := range rows {
		if c.cfg.Keyspace != "" && !strings.EqualFold(r.Keyspace, c.cfg.Keyspace) {
			continue
		}
		if !filter.AllowsObject(r.Keyspace, r.Keyspace, r.Table) {
			continue
		}
		isPK := r.Kind == "partition_key" || r.Kind == "clustering"
		out = append(out, connectors.Field{
			Database: r.Keyspace,
			Schema:   r.Keyspace,
			Table:    r.Table,
			Name:     r.Name,
			Type:     r.Type,
			IsPK:     isPK,
			Nullable: !isPK,
		})
	}
	return out, nil
}

// DiscoverStatistics returns estimated partition counts for allowed Cassandra tables.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structs, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	estRows, _ := c.client.SizeEstimates(ctx)
	estMap := make(map[string]int64, len(estRows))
	for _, e := range estRows {
		estMap[e.Keyspace+"."+e.Table] = e.Count
	}

	out := make([]connectors.Statistic, 0, len(structs))
	for _, st := range structs {
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: estMap[st.Schema+"."+st.Name],
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in V1.
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}

var _ = fmt.Sprintf
