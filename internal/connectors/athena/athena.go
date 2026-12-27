package athena

import (
	"context"
	"net/http"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config defines connection settings for the AWS Athena connector.
type Config struct {
	TargetID    string
	BaseURL     string
	Host        string
	Port        int
	Region      string
	CatalogName string
	Database    string
	AccessKey   string `json:"-" yaml:"-"`
	SecretKey   string `json:"-" yaml:"-"`
}

// Connector implements Read-Only V1 metadata discovery for AWS Athena.
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new Read-Only AWS Athena connector.
func NewConnector(cfg Config) *Connector {
	if strings.TrimSpace(cfg.Region) == "" {
		cfg.Region = "us-east-1"
	}
	if strings.TrimSpace(cfg.CatalogName) == "" {
		cfg.CatalogName = "AwsDataCatalog"
	}
	return &Connector{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}
}

func (c *Connector) awsCfg() restutil.AWSJSONConfig {
	return restutil.AWSJSONConfig{
		BaseURL:      c.cfg.BaseURL,
		Host:         c.cfg.Host,
		Port:         c.cfg.Port,
		DefaultPort:  5000,
		Region:       c.cfg.Region,
		Service:      "athena",
		TargetPrefix: "AmazonAthena",
		ContentType:  "application/x-amz-json-1.1",
		AccessKey:    c.cfg.AccessKey,
		SecretKey:    c.cfg.SecretKey,
		EngineName:   "athena",
	}
}

// Connect verifies Athena connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies Athena reachability with ListDataCatalogs.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "ListDataCatalogs", map[string]any{"MaxResults": 1}, &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Athena engine metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "athena",
		Version: "v3",
	}, nil
}

type listDatabasesResponse struct {
	DatabaseList []struct {
		Name string `json:"Name"`
	} `json:"DatabaseList"`
	NextToken string `json:"NextToken"`
}

type tableMetadata struct {
	Name      string `json:"Name"`
	TableType string `json:"TableType"`
	Columns   []struct {
		Name string `json:"Name"`
		Type string `json:"Type"`
	} `json:"Columns"`
	PartitionKeys []struct {
		Name string `json:"Name"`
		Type string `json:"Type"`
	} `json:"PartitionKeys"`
}

type listTableMetadataResponse struct {
	TableMetadataList []tableMetadata `json:"TableMetadataList"`
	NextToken         string          `json:"NextToken"`
}

func (c *Connector) listDatabases(ctx context.Context) ([]string, error) {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return []string{strings.TrimSpace(c.cfg.Database)}, nil
	}
	var dbs []string
	var next string
	for {
		req := map[string]any{"CatalogName": c.cfg.CatalogName}
		if next != "" {
			req["NextToken"] = next
		}
		var resp listDatabasesResponse
		if err := restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "ListDatabases", req, &resp); err != nil {
			return nil, err
		}
		for _, db := range resp.DatabaseList {
			if db.Name != "" {
				dbs = append(dbs, db.Name)
			}
		}
		if resp.NextToken == "" {
			break
		}
		next = resp.NextToken
	}
	return dbs, nil
}

func (c *Connector) listTables(ctx context.Context, db string) ([]tableMetadata, error) {
	var tables []tableMetadata
	var next string
	for {
		req := map[string]any{"CatalogName": c.cfg.CatalogName, "DatabaseName": db}
		if next != "" {
			req["NextToken"] = next
		}
		var resp listTableMetadataResponse
		if err := restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "ListTableMetadata", req, &resp); err != nil {
			return nil, err
		}
		tables = append(tables, resp.TableMetadataList...)
		if resp.NextToken == "" {
			break
		}
		next = resp.NextToken
	}
	return tables, nil
}

// DiscoverStructures lists Athena tables across allowed databases.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	dbs, err := c.listDatabases(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	var out []connectors.Structure
	for _, db := range dbs {
		if !filter.AllowsDatabase(db) {
			continue
		}
		tables, err := c.listTables(ctx, db)
		if err != nil {
			return nil, err
		}
		for _, tbl := range tables {
			if !filter.AllowsObject(c.cfg.CatalogName, db, tbl.Name) {
				continue
			}
			typ := strings.ToLower(strings.TrimSpace(tbl.TableType))
			if typ == "" {
				typ = "table"
			}
			out = append(out, connectors.Structure{
				Database: c.cfg.CatalogName,
				Schema:   db,
				Name:     tbl.Name,
				Type:     typ,
			})
		}
	}
	return out, nil
}

// DiscoverFields returns columns and partition keys for discovered Athena tables.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	dbs, err := c.listDatabases(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	var out []connectors.Field
	for _, db := range dbs {
		if !filter.AllowsDatabase(db) {
			continue
		}
		tables, err := c.listTables(ctx, db)
		if err != nil {
			return nil, err
		}
		for _, tbl := range tables {
			if !filter.AllowsObject(c.cfg.CatalogName, db, tbl.Name) {
				continue
			}
			for _, col := range tbl.Columns {
				out = append(out, connectors.Field{
					Database: c.cfg.CatalogName,
					Schema:   db,
					Table:    tbl.Name,
					Name:     col.Name,
					Type:     col.Type,
					Nullable: true,
				})
			}
			for _, pk := range tbl.PartitionKeys {
				out = append(out, connectors.Field{
					Database: c.cfg.CatalogName,
					Schema:   db,
					Table:    tbl.Name,
					Name:     pk.Name,
					Type:     pk.Type,
					IsPK:     true,
					Nullable: false,
				})
			}
		}
	}
	return out, nil
}

// DiscoverStatistics returns table entries for discovered Athena tables.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	structures, err := c.DiscoverStructures(ctx, effectiveScope)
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

// DiscoverUsers returns an empty slice in Read-Only V1 for Athena.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
