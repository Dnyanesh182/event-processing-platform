// Package mongodb provides MongoDB client and repository implementations.
package mongodb

import (
	"context"
	"fmt"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/pkg/config"
	"github.com/eventplatform/realtime-analytics/internal/pkg/logging"
	"github.com/eventplatform/realtime-analytics/internal/pkg/metrics"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.uber.org/zap"
)

// Client wraps the MongoDB client with additional functionality.
type Client struct {
	client   *mongo.Client
	database *mongo.Database
	logger   *logging.Logger
}

// NewClient creates a new MongoDB client.
func NewClient(ctx context.Context, cfg config.MongoDBConfig) (*Client, error) {
	logger := logging.Default().WithComponent("mongodb")

	clientOpts := options.Client().
		ApplyURI(cfg.URI).
		SetMaxPoolSize(cfg.MaxPoolSize).
		SetMinPoolSize(cfg.MinPoolSize).
		SetMaxConnIdleTime(5 * time.Minute).
		SetServerSelectionTimeout(5 * time.Second).
		SetConnectTimeout(10 * time.Second)

	client, err := mongo.Connect(ctx, clientOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to MongoDB: %w", err)
	}

	// Ping to verify connection
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := client.Ping(pingCtx, nil); err != nil {
		return nil, fmt.Errorf("failed to ping MongoDB: %w", err)
	}

	logger.Info("connected to MongoDB",
		zap.String("database", cfg.Database),
	)

	return &Client{
		client:   client,
		database: client.Database(cfg.Database),
		logger:   logger,
	}, nil
}

// Database returns the database instance.
func (c *Client) Database() *mongo.Database {
	return c.database
}

// Collection returns a collection with metrics wrapping.
func (c *Client) Collection(name string) *mongo.Collection {
	return c.database.Collection(name)
}

// Close closes the MongoDB connection.
func (c *Client) Close(ctx context.Context) error {
	c.logger.Info("closing MongoDB connection")
	return c.client.Disconnect(ctx)
}

// CreateIndexes creates the required indexes for all collections.
func (c *Client) CreateIndexes(ctx context.Context) error {
	c.logger.Info("creating indexes")

	// Events collection indexes
	eventsIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "partition", Value: 1}, {Key: "offset", Value: 1}},
			Options: options.Index().SetName("partition_offset"),
		},
		{
			Keys:    bson.D{{Key: "event_id", Value: 1}},
			Options: options.Index().SetName("event_id").SetUnique(true),
		},
		{
			Keys:    bson.D{{Key: "timestamp", Value: 1}},
			Options: options.Index().SetName("timestamp"),
		},
		{
			Keys:    bson.D{{Key: "type", Value: 1}, {Key: "timestamp", Value: 1}},
			Options: options.Index().SetName("type_timestamp"),
		},
		{
			Keys:    bson.D{{Key: "received_at", Value: 1}},
			Options: options.Index().SetName("received_at_ttl").SetExpireAfterSeconds(604800), // 7 days TTL
		},
	}

	if _, err := c.Collection("events").Indexes().CreateMany(ctx, eventsIndexes); err != nil {
		return fmt.Errorf("failed to create events indexes: %w", err)
	}

	// Offsets collection indexes
	offsetsIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "group", Value: 1}, {Key: "partition", Value: 1}},
			Options: options.Index().SetName("group_partition").SetUnique(true),
		},
	}

	if _, err := c.Collection("offsets").Indexes().CreateMany(ctx, offsetsIndexes); err != nil {
		return fmt.Errorf("failed to create offsets indexes: %w", err)
	}

	// Metrics buckets collection indexes
	metricsIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "bucket_start", Value: 1}, {Key: "event_type", Value: 1}, {Key: "interval", Value: 1}},
			Options: options.Index().SetName("bucket_lookup").SetUnique(true),
		},
		{
			Keys:    bson.D{{Key: "event_type", Value: 1}, {Key: "bucket_start", Value: -1}},
			Options: options.Index().SetName("type_time"),
		},
		{
			Keys:    bson.D{{Key: "bucket_start", Value: 1}},
			Options: options.Index().SetName("bucket_start_ttl").SetExpireAfterSeconds(2592000), // 30 days TTL
		},
	}

	if _, err := c.Collection("metrics_buckets").Indexes().CreateMany(ctx, metricsIndexes); err != nil {
		return fmt.Errorf("failed to create metrics indexes: %w", err)
	}

	// Users collection indexes
	usersIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "email", Value: 1}},
			Options: options.Index().SetName("email").SetUnique(true),
		},
	}

	if _, err := c.Collection("users").Indexes().CreateMany(ctx, usersIndexes); err != nil {
		return fmt.Errorf("failed to create users indexes: %w", err)
	}

	// API Keys collection indexes
	apiKeysIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "key_hash", Value: 1}},
			Options: options.Index().SetName("key_hash").SetUnique(true),
		},
		{
			Keys:    bson.D{{Key: "user_id", Value: 1}},
			Options: options.Index().SetName("user_id"),
		},
	}

	if _, err := c.Collection("api_keys").Indexes().CreateMany(ctx, apiKeysIndexes); err != nil {
		return fmt.Errorf("failed to create api_keys indexes: %w", err)
	}

	// Sessions collection indexes
	sessionsIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "user_id", Value: 1}},
			Options: options.Index().SetName("user_id"),
		},
		{
			Keys:    bson.D{{Key: "refresh_token_hash", Value: 1}},
			Options: options.Index().SetName("refresh_token"),
		},
		{
			Keys:    bson.D{{Key: "expires_at", Value: 1}},
			Options: options.Index().SetName("expires_at_ttl").SetExpireAfterSeconds(0),
		},
	}

	if _, err := c.Collection("sessions").Indexes().CreateMany(ctx, sessionsIndexes); err != nil {
		return fmt.Errorf("failed to create sessions indexes: %w", err)
	}

	c.logger.Info("indexes created successfully")
	return nil
}

// HealthCheck performs a health check on the MongoDB connection.
func (c *Client) HealthCheck(ctx context.Context) error {
	return c.client.Ping(ctx, nil)
}

// WithMetrics wraps a MongoDB operation with metrics collection.
func WithMetrics[T any](operation, collection string, fn func() (T, error)) (T, error) {
	startTime := time.Now()
	result, err := fn()
	latency := time.Since(startTime)

	status := "success"
	if err != nil {
		status = "error"
	}

	metrics.MongoDBOperationsTotal.WithLabelValues(operation, collection, status).Inc()
	metrics.MongoDBOperationLatency.WithLabelValues(operation, collection).Observe(latency.Seconds())

	return result, err
}
