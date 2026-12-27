package bigtable

import (
	"context"
	"fmt"
	"strings"

	gcpbt "cloud.google.com/go/bigtable"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"rl-probe/internal/connectors"
)

// Config defines connection settings for the Google Cloud Bigtable connector.
type Config struct {
	TargetID   string
	Host       string
	Port       int
	ProjectID  string
	InstanceID string
}

// Connector implements Read-Only V1 metadata discovery for Google Cloud Bigtable.
type Connector struct {
	cfg   Config
	admin *gcpbt.AdminClient
	conn  *grpc.ClientConn
}

// NewConnector creates a new Read-Only Cloud Bigtable connector.
func NewConnector(cfg Config) *Connector {
	return &Connector{cfg: cfg}
}

func (c *Connector) projectID() string {
	if strings.TrimSpace(c.cfg.ProjectID) != "" {
		return strings.TrimSpace(c.cfg.ProjectID)
	}
	return "local-gcp"
}

func (c *Connector) instanceID() string {
	if strings.TrimSpace(c.cfg.InstanceID) != "" {
		return strings.TrimSpace(c.cfg.InstanceID)
	}
	return "local-instance"
}

// Connect establishes an admin connection to Cloud Bigtable (or its local emulator).
func (c *Connector) Connect(ctx context.Context) error {
	if c.admin != nil {
		return c.Ping(ctx)
	}
	var opts []option.ClientOption
	if strings.TrimSpace(c.cfg.Host) != "" || c.cfg.Port > 0 {
		host := strings.TrimSpace(c.cfg.Host)
		if host == "" {
			host = "127.0.0.1"
		}
		port := c.cfg.Port
		if port <= 0 {
			port = 8086
		}
		addr := fmt.Sprintf("%s:%d", host, port)
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return fmt.Errorf("bigtable dial %s: %w", addr, err)
		}
		c.conn = conn
		opts = append(opts, option.WithGRPCConn(conn))
	}

	admin, err := gcpbt.NewAdminClient(ctx, c.projectID(), c.instanceID(), opts...)
	if err != nil {
		if c.conn != nil {
			_ = c.conn.Close()
			c.conn = nil
		}
		return fmt.Errorf("bigtable admin client: %w", err)
	}
	c.admin = admin
	return c.Ping(ctx)
}

// Ping verifies that the Bigtable admin endpoint responds to Tables().
func (c *Connector) Ping(ctx context.Context) error {
	if c.admin == nil {
		if err := c.Connect(ctx); err != nil {
			return err
		}
	}
	_, err := c.admin.Tables(ctx)
	return err
}

// Close closes the Bigtable admin client and underlying gRPC connection.
func (c *Connector) Close() error {
	var firstErr error
	if c.admin != nil {
		if err := c.admin.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		c.admin = nil
	}
	if c.conn != nil {
		if err := c.conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		c.conn = nil
	}
	return firstErr
}

// DiscoverMetadata returns Bigtable engine metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "bigtable",
		Version: "v2",
	}, nil
}

// DiscoverStructures lists Bigtable tables in the configured project/instance.
func (c *Connector) DiscoverStructures(ctx context.Context, scope map[string]any) ([]connectors.Structure, error) {
	if c.admin == nil {
		if err := c.Connect(ctx); err != nil {
			return nil, err
		}
	}
	tables, err := c.admin.Tables(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(scope)
	project := c.projectID()
	instance := c.instanceID()

	var out []connectors.Structure
	for _, tbl := range tables {
		if !filter.AllowsObject(project, instance, tbl) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: project,
			Schema:   instance,
			Name:     tbl,
			Type:     "table",
		})
	}
	return out, nil
}

// DiscoverFields returns row_key and column families for each discovered Bigtable table.
func (c *Connector) DiscoverFields(ctx context.Context, scope map[string]any) ([]connectors.Field, error) {
	structures, err := c.DiscoverStructures(ctx, scope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, st := range structures {
		out = append(out, connectors.Field{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			Name:     "row_key",
			Type:     "bytes",
			IsPK:     true,
			Nullable: false,
		})
		info, err := c.admin.TableInfo(ctx, st.Name)
		if err != nil {
			return nil, err
		}
		for _, fam := range info.Families {
			out = append(out, connectors.Field{
				Database: st.Database,
				Schema:   st.Schema,
				Table:    st.Name,
				Name:     fam,
				Type:     "column_family",
				Nullable: true,
			})
		}
	}
	return out, nil
}

// DiscoverStatistics returns table entries without performing full-table row scans.
func (c *Connector) DiscoverStatistics(ctx context.Context, scope map[string]any) ([]connectors.Statistic, error) {
	structures, err := c.DiscoverStructures(ctx, scope)
	if err != nil {
		return nil, err
	}
	out := make([]connectors.Statistic, 0, len(structures))
	for _, st := range structures {
		out = append(out, connectors.Statistic{
			Database: st.Database,
			Schema:   st.Schema,
			Table:    st.Name,
			RowCount: 0,
		})
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in Read-Only V1 for Bigtable.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
