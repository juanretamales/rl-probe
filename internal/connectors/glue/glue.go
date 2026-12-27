package glue

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config defines connection settings for the AWS Glue Data Catalog connector.
type Config struct {
	TargetID  string
	BaseURL   string
	Host      string
	Port      int
	Region    string
	Database  string
	AccessKey string `json:"-" yaml:"-"`
	SecretKey string `json:"-" yaml:"-"`
}

// Connector implements Read-Only V1 metadata discovery for AWS Glue Data Catalog.
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new Read-Only AWS Glue connector.
func NewConnector(cfg Config) *Connector {
	if strings.TrimSpace(cfg.Region) == "" {
		cfg.Region = "us-east-1"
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
		Service:      "glue",
		TargetPrefix: "AWSGlue",
		ContentType:  "application/x-amz-json-1.1",
		AccessKey:    c.cfg.AccessKey,
		SecretKey:    c.cfg.SecretKey,
		EngineName:   "glue",
	}
}

// Connect verifies Glue Data Catalog connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies Glue reachability with GetDatabases.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "GetDatabases", map[string]any{"MaxResults": 1}, &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns Glue engine metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "glue",
		Version: "v1",
	}, nil
}

type getDatabasesResponse struct {
	DatabaseList []struct {
		Name string `json:"Name"`
	} `json:"DatabaseList"`
	NextToken string `json:"NextToken"`
}

type glueTable struct {
	Name              string            `json:"Name"`
	TableType         string            `json:"TableType"`
	Parameters        map[string]string `json:"Parameters"`
	StorageDescriptor *struct {
		Columns []struct {
			Name string `json:"Name"`
			Type string `json:"Type"`
		} `json:"Columns"`
	} `json:"StorageDescriptor"`
	PartitionKeys []struct {
		Name string `json:"Name"`
		Type string `json:"Type"`
	} `json:"PartitionKeys"`
}

type getTablesResponse struct {
	TableList []glueTable `json:"TableList"`
	NextToken string      `json:"NextToken"`
}

func (c *Connector) listDatabases(ctx context.Context) ([]string, error) {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return []string{strings.TrimSpace(c.cfg.Database)}, nil
	}
	var dbs []string
	var next string
	for {
		req := map[string]any{}
		if next != "" {
			req["NextToken"] = next
		}
		var resp getDatabasesResponse
		if err := restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "GetDatabases", req, &resp); err != nil {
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

func (c *Connector) listTables(ctx context.Context, db string) ([]glueTable, error) {
	var tables []glueTable
	var next string
	for {
		req := map[string]any{"DatabaseName": db}
		if next != "" {
			req["NextToken"] = next
		}
		var resp getTablesResponse
		if err := restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "GetTables", req, &resp); err != nil {
			return nil, err
		}
		tables = append(tables, resp.TableList...)
		if resp.NextToken == "" {
			break
		}
		next = resp.NextToken
	}
	return tables, nil
}

// DiscoverStructures lists Glue catalog tables across allowed databases.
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
			if !filter.AllowsObject(db, db, tbl.Name) {
				continue
			}
			typ := strings.ToLower(strings.TrimSpace(tbl.TableType))
			if typ == "" {
				typ = "table"
			}
			out = append(out, connectors.Structure{
				Database: db,
				Schema:   db,
				Name:     tbl.Name,
				Type:     typ,
			})
		}
	}
	return out, nil
}

// DiscoverFields returns columns and partition keys for discovered Glue tables.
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
			if !filter.AllowsObject(db, db, tbl.Name) {
				continue
			}
			if tbl.StorageDescriptor != nil {
				for _, col := range tbl.StorageDescriptor.Columns {
					out = append(out, connectors.Field{
						Database: db,
						Schema:   db,
						Table:    tbl.Name,
						Name:     col.Name,
						Type:     col.Type,
						Nullable: true,
					})
				}
			}
			for _, pk := range tbl.PartitionKeys {
				out = append(out, connectors.Field{
					Database: db,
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

// DiscoverStatistics returns table row counts from Glue table parameters when available.
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	dbs, err := c.listDatabases(ctx)
	if err != nil {
		return nil, err
	}
	filter := connectors.ParseScopeFilter(effectiveScope)
	var out []connectors.Statistic
	for _, db := range dbs {
		if !filter.AllowsDatabase(db) {
			continue
		}
		tables, err := c.listTables(ctx, db)
		if err != nil {
			return nil, err
		}
		for _, tbl := range tables {
			if !filter.AllowsObject(db, db, tbl.Name) {
				continue
			}
			var rowCount int64
			if v, ok := tbl.Parameters["numRows"]; ok {
				if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
					rowCount = parsed
				}
			}
			out = append(out, connectors.Statistic{
				Database: db,
				Schema:   db,
				Table:    tbl.Name,
				RowCount: rowCount,
			})
		}
	}
	return out, nil
}

// DiscoverUsers returns an empty slice in Read-Only V1 for Glue.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
