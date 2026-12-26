package mongodb

import (
	"context"
	"fmt"
	"slices"
	"time"

	"rl-probe/internal/connectors"
	"rl-probe/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// MongoDriver defines the abstraction for MongoDB database operations
type MongoDriver interface {
	Ping(ctx context.Context) error
	GetBuildInfo(ctx context.Context) (string, error)
	ListCollections(ctx context.Context) ([]string, error)
	SampleFields(ctx context.Context, collName string) ([]connectors.Field, error)
	GetCollectionStats(ctx context.Context, collName string) (int64, int64, error)
	ListUsers(ctx context.Context) ([]connectors.User, error)
	Close(ctx context.Context) error
}

// Connector implements the connectors.Connector interface for MongoDB
type Connector struct {
	driver   MongoDriver
	database string
}

// NewConnector creates a new MongoDB connector with a custom MongoDriver (useful for testing)
func NewConnector(driver MongoDriver, database string) *Connector {
	return &Connector{
		driver:   driver,
		database: database,
	}
}

// NewDefaultConnector creates a new MongoDB connector with a real MongoDB client
func NewDefaultConnector(client *mongo.Client, databaseName string) *Connector {
	return &Connector{
		driver:   newRealMongoDriver(client, databaseName),
		database: databaseName,
	}
}

// Connect verifies driver readiness
func (c *Connector) Connect(ctx context.Context) error {
	return nil
}

// Ping verifies connection to the MongoDB cluster
func (c *Connector) Ping(ctx context.Context) error {
	if err := c.driver.Ping(ctx); err != nil {
		return domain.NewError(domain.ErrConnectivityError, "failed to ping mongodb", err)
	}
	return nil
}

// Close terminates connection to MongoDB
func (c *Connector) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.driver.Close(ctx)
}

// DiscoverMetadata returns the MongoDB version
func (c *Connector) DiscoverMetadata(ctx context.Context) (*connectors.Metadata, error) {
	version, err := c.driver.GetBuildInfo(ctx)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to retrieve mongodb version", err)
	}

	return &connectors.Metadata{
		Name:    "mongodb",
		Version: version,
	}, nil
}

// DiscoverStructures returns collections within the database as structures
func (c *Connector) DiscoverStructures(ctx context.Context, effectiveScope map[string]any) ([]connectors.Structure, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Structure{}, nil
	}
	if scope.HasDatabases && !slices.Contains(scope.Databases, c.database) {
		return []connectors.Structure{}, nil
	}

	collections, err := c.driver.ListCollections(ctx)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to list mongodb collections", err)
	}

	var structures []connectors.Structure
	for _, coll := range collections {
		if scope.HasSchemas && !slices.Contains(scope.Schemas, coll) {
			continue
		}
		if scope.HasTables && !slices.Contains(scope.Tables, coll) {
			continue
		}
		structures = append(structures, connectors.Structure{
			Database: c.database,
			Schema:   c.database,
			Name:     coll,
			Type:     "collection",
		})
	}

	return structures, nil
}

// DiscoverFields returns sampled schema fields from collections
func (c *Connector) DiscoverFields(ctx context.Context, effectiveScope map[string]any) ([]connectors.Field, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Field{}, nil
	}
	if scope.HasDatabases && !slices.Contains(scope.Databases, c.database) {
		return []connectors.Field{}, nil
	}

	collections, err := c.driver.ListCollections(ctx)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to list mongodb collections for fields", err)
	}

	var allFields []connectors.Field
	for _, coll := range collections {
		if scope.HasSchemas && !slices.Contains(scope.Schemas, coll) {
			continue
		}
		if scope.HasTables && !slices.Contains(scope.Tables, coll) {
			continue
		}

		fields, err := c.driver.SampleFields(ctx, coll)
		if err != nil {
			return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("failed to sample fields from %s", coll), err)
		}
		allFields = append(allFields, fields...)
	}

	return allFields, nil
}

// DiscoverStatistics returns collection document counts and storage size
func (c *Connector) DiscoverStatistics(ctx context.Context, effectiveScope map[string]any) ([]connectors.Statistic, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.IsEmptyObjectScope() {
		return []connectors.Statistic{}, nil
	}
	if scope.HasDatabases && !slices.Contains(scope.Databases, c.database) {
		return []connectors.Statistic{}, nil
	}

	collections, err := c.driver.ListCollections(ctx)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to list mongodb collections for statistics", err)
	}

	var stats []connectors.Statistic
	for _, coll := range collections {
		if scope.HasSchemas && !slices.Contains(scope.Schemas, coll) {
			continue
		}
		if scope.HasTables && !slices.Contains(scope.Tables, coll) {
			continue
		}

		docCount, sizeBytes, err := c.driver.GetCollectionStats(ctx, coll)
		if err != nil {
			return nil, domain.NewError(domain.ErrQueryError, fmt.Sprintf("failed to get stats for %s", coll), err)
		}

		stats = append(stats, connectors.Statistic{
			Database: c.database,
			Schema:   c.database,
			Table:    coll,
			RowCount: docCount,
			Size:     sizeBytes,
		})
	}

	return stats, nil
}

// DiscoverUsers returns database users and roles
func (c *Connector) DiscoverUsers(ctx context.Context, effectiveScope map[string]any) ([]connectors.User, error) {
	scope := connectors.ParseScopeFilter(effectiveScope)
	if scope.HasUsers && len(scope.Users) == 0 {
		return []connectors.User{}, nil
	}

	users, err := c.driver.ListUsers(ctx)
	if err != nil {
		return nil, domain.NewError(domain.ErrQueryError, "failed to list mongodb users", err)
	}
	if !scope.HasUsers {
		return users, nil
	}

	filtered := make([]connectors.User, 0, len(users))
	for _, u := range users {
		if scope.AllowsUser(u.Username) {
			filtered = append(filtered, u)
		}
	}
	return filtered, nil
}

// --- Real Driver Implementation ---

type realMongoDriver struct {
	client   *mongo.Client
	database string
}

func newRealMongoDriver(client *mongo.Client, database string) *realMongoDriver {
	return &realMongoDriver{
		client:   client,
		database: database,
	}
}

func (r *realMongoDriver) Ping(ctx context.Context) error {
	return r.client.Ping(ctx, readpref.Primary())
}

func (r *realMongoDriver) GetBuildInfo(ctx context.Context) (string, error) {
	adminDB := r.client.Database("admin")
	var result bson.M
	if err := adminDB.RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&result); err != nil {
		return "", err
	}
	if v, ok := result["version"].(string); ok {
		return v, nil
	}
	return "unknown", nil
}

func (r *realMongoDriver) ListCollections(ctx context.Context) ([]string, error) {
	db := r.client.Database(r.database)
	return db.ListCollectionNames(ctx, bson.D{})
}

func (r *realMongoDriver) SampleFields(ctx context.Context, collName string) ([]connectors.Field, error) {
	db := r.client.Database(r.database)
	coll := db.Collection(collName)

	findOpts := options.Find().SetLimit(10)
	cursor, err := coll.Find(ctx, bson.D{}, findOpts)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	fieldMap := make(map[string]string)
	for cursor.Next(ctx) {
		var doc bson.M
		if err := cursor.Decode(&doc); err != nil {
			continue
		}
		for k, v := range doc {
			if _, exists := fieldMap[k]; !exists {
				fieldMap[k] = bsonTypeString(v)
			}
		}
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}

	var fields []connectors.Field
	for k, t := range fieldMap {
		fields = append(fields, connectors.Field{
			Database: r.database,
			Schema:   r.database,
			Table:    collName,
			Name:     k,
			Type:     t,
			IsPK:     (k == "_id"),
			Nullable: true,
		})
	}

	return fields, nil
}

func (r *realMongoDriver) GetCollectionStats(ctx context.Context, collName string) (int64, int64, error) {
	db := r.client.Database(r.database)
	coll := db.Collection(collName)

	count, err := coll.EstimatedDocumentCount(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return 0, 0, ctx.Err()
		}
		count = 0
	}

	var statsResult bson.M
	var sizeBytes int64 = 0
	if err := db.RunCommand(ctx, bson.D{{Key: "collStats", Value: collName}}).Decode(&statsResult); err == nil {
		if s, ok := statsResult["size"].(int32); ok {
			sizeBytes = int64(s)
		} else if s, ok := statsResult["size"].(int64); ok {
			sizeBytes = s
		} else if s, ok := statsResult["size"].(float64); ok {
			sizeBytes = int64(s)
		}
	}

	return count, sizeBytes, nil
}

func (r *realMongoDriver) ListUsers(ctx context.Context) ([]connectors.User, error) {
	adminDB := r.client.Database("admin")
	var result bson.M
	if err := adminDB.RunCommand(ctx, bson.D{{Key: "usersInfo", Value: 1}}).Decode(&result); err != nil {
		// If lack of permissions on admin, return empty users list without failing
		return []connectors.User{}, nil
	}

	var users []connectors.User
	if rawUsers, ok := result["users"].(bson.A); ok {
		for _, rawUser := range rawUsers {
			if uMap, ok := rawUser.(bson.M); ok {
				var u connectors.User
				if userStr, ok := uMap["user"].(string); ok {
					u.Username = userStr
				}
				if roles, ok := uMap["roles"].(bson.A); ok {
					for _, r := range roles {
						if rMap, ok := r.(bson.M); ok {
							if roleName, ok := rMap["role"].(string); ok {
								u.Permissions = append(u.Permissions, roleName)
							}
						}
					}
				}
				users = append(users, u)
			}
		}
	}

	return users, nil
}

func (r *realMongoDriver) Close(ctx context.Context) error {
	if r.client != nil {
		return r.client.Disconnect(ctx)
	}
	return nil
}

func bsonTypeString(v any) string {
	if v == nil {
		return "null"
	}
	switch v.(type) {
	case string:
		return "string"
	case int, int32:
		return "int"
	case int64:
		return "long"
	case float64:
		return "double"
	case bool:
		return "bool"
	case time.Time:
		return "date"
	case bson.M, bson.D:
		return "object"
	case bson.A:
		return "array"
	case bson.ObjectID:
		return "objectId"
	default:
		return fmt.Sprintf("%T", v)
	}
}
