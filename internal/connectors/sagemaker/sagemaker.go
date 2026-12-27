package sagemaker

import (
	"context"
	"net/http"
	"strings"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/connectors/restutil"
)

// Config defines connection settings for the AWS SageMaker connector.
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

// Connector implements Read-Only V1 metadata discovery for AWS SageMaker.
type Connector struct {
	cfg        Config
	httpClient *http.Client
}

// NewConnector creates a new Read-Only AWS SageMaker connector.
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
		Service:      "api.sagemaker",
		SigningName:  "sagemaker",
		TargetPrefix: "SageMaker",
		ContentType:  "application/x-amz-json-1.1",
		AccessKey:    c.cfg.AccessKey,
		SecretKey:    c.cfg.SecretKey,
		EngineName:   "sagemaker",
	}
}

func (c *Connector) dbName() string {
	if strings.TrimSpace(c.cfg.Database) != "" {
		return strings.TrimSpace(c.cfg.Database)
	}
	return c.cfg.Region
}

// Connect verifies SageMaker connectivity.
func (c *Connector) Connect(ctx context.Context) error {
	return c.Ping(ctx)
}

// Ping verifies SageMaker reachability with ListModels.
func (c *Connector) Ping(ctx context.Context) error {
	var out map[string]any
	return restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "ListModels", map[string]any{"MaxResults": 1}, &out)
}

// Close closes idle HTTP connections.
func (c *Connector) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}

// DiscoverMetadata returns SageMaker engine metadata.
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	if err := c.Ping(ctx); err != nil {
		return nil, err
	}
	return &connectors.Metadata{
		Name:    "sagemaker",
		Version: "v1",
	}, nil
}

type listModelsResponse struct {
	Models []struct {
		ModelName string `json:"ModelName"`
	} `json:"Models"`
}

type listFeatureGroupsResponse struct {
	FeatureGroupSummaries []struct {
		FeatureGroupName string `json:"FeatureGroupName"`
	} `json:"FeatureGroupSummaries"`
}

type describeFeatureGroupResponse struct {
	FeatureDefinitions []struct {
		FeatureName string `json:"FeatureName"`
		FeatureType string `json:"FeatureType"`
	} `json:"FeatureDefinitions"`
}

// DiscoverStructures lists SageMaker models and feature groups.
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	filter := connectors.ParseScopeFilter(effectiveScope)
	db := c.dbName()

	var modelsResp listModelsResponse
	if err := restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "ListModels", map[string]any{}, &modelsResp); err != nil {
		return nil, err
	}
	var fgResp listFeatureGroupsResponse
	_ = restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "ListFeatureGroups", map[string]any{}, &fgResp)

	var out []connectors.Structure
	for _, m := range modelsResp.Models {
		if !filter.AllowsObject(db, "models", m.ModelName) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: db,
			Schema:   "models",
			Name:     m.ModelName,
			Type:     "model",
		})
	}
	for _, fg := range fgResp.FeatureGroupSummaries {
		if !filter.AllowsObject(db, "feature_groups", fg.FeatureGroupName) {
			continue
		}
		out = append(out, connectors.Structure{
			Database: db,
			Schema:   "feature_groups",
			Name:     fg.FeatureGroupName,
			Type:     "feature_group",
		})
	}
	return out, nil
}

// DiscoverFields returns feature definitions for feature groups and metadata fields for models.
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	structures, err := c.DiscoverStructures(ctx, effectiveScope)
	if err != nil {
		return nil, err
	}
	var out []connectors.Field
	for _, st := range structures {
		if st.Type == "feature_group" {
			var desc describeFeatureGroupResponse
			if err := restutil.DoAWSJSON(ctx, c.httpClient, c.awsCfg(), "DescribeFeatureGroup", map[string]any{"FeatureGroupName": st.Name}, &desc); err == nil && len(desc.FeatureDefinitions) > 0 {
				for _, fd := range desc.FeatureDefinitions {
					out = append(out, connectors.Field{
						Database: st.Database,
						Schema:   st.Schema,
						Table:    st.Name,
						Name:     fd.FeatureName,
						Type:     strings.ToLower(fd.FeatureType),
						Nullable: false,
					})
				}
				continue
			}
		}
		out = append(out,
			connectors.Field{Database: st.Database, Schema: st.Schema, Table: st.Name, Name: "model_name", Type: "string", IsPK: true},
			connectors.Field{Database: st.Database, Schema: st.Schema, Table: st.Name, Name: "model_arn", Type: "string"},
		)
	}
	return out, nil
}

// DiscoverStatistics returns basic entries for discovered SageMaker resources.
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

// DiscoverUsers returns an empty slice in Read-Only V1 for SageMaker.
func (c *Connector) DiscoverUsers(ctx context.Context, _ map[string]any) ([]connectors.User, error) {
	return []connectors.User{}, nil
}
