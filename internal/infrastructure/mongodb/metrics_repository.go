// Package mongodb provides metrics repository implementation.
package mongodb

import (
	"context"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/domain/analytics"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// MetricsRepository implements the analytics.MetricsRepository interface.
type MetricsRepository struct {
	collection *mongo.Collection
}

// NewMetricsRepository creates a new metrics repository.
func NewMetricsRepository(client *Client) *MetricsRepository {
	return &MetricsRepository{
		collection: client.Collection("metrics_buckets"),
	}
}

// SaveBucket persists or updates a metrics bucket.
func (r *MetricsRepository) SaveBucket(ctx context.Context, bucket *analytics.MetricsBucket) error {
	filter := bson.M{
		"bucket_start": bucket.BucketStart,
		"event_type":   bucket.EventType,
		"interval":     bucket.Interval,
	}

	update := bson.M{
		"$set": bson.M{
			"bucket_end": bucket.BucketEnd,
			"dimensions": bucket.Dimensions,
			"metrics":    bucket.Metrics,
			"updated_at": time.Now().UTC(),
		},
	}

	opts := options.Update().SetUpsert(true)

	_, err := WithMetrics("update_one", "metrics_buckets", func() (*mongo.UpdateResult, error) {
		return r.collection.UpdateOne(ctx, filter, update, opts)
	})

	return err
}

// GetBucket retrieves a specific metrics bucket.
func (r *MetricsRepository) GetBucket(ctx context.Context, eventType string, bucketStart time.Time, interval int) (*analytics.MetricsBucket, error) {
	filter := bson.M{
		"bucket_start": bucketStart,
		"event_type":   eventType,
		"interval":     interval,
	}

	var bucket analytics.MetricsBucket

	_, err := WithMetrics("find_one", "metrics_buckets", func() (*analytics.MetricsBucket, error) {
		err := r.collection.FindOne(ctx, filter).Decode(&bucket)
		return &bucket, err
	})

	if err == mongo.ErrNoDocuments {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	return &bucket, nil
}

// GetBuckets retrieves metrics buckets for a time range.
func (r *MetricsRepository) GetBuckets(ctx context.Context, query analytics.MetricsQuery) ([]*analytics.MetricsBucket, error) {
	filter := bson.M{
		"bucket_start": bson.M{
			"$gte": query.StartTime,
			"$lte": query.EndTime,
		},
		"interval": query.Interval,
	}

	if len(query.EventTypes) > 0 {
		filter["event_type"] = bson.M{"$in": query.EventTypes}
	}

	for key, value := range query.Dimensions {
		filter["dimensions."+key] = value
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "bucket_start", Value: 1}})

	if query.Limit > 0 {
		opts.SetLimit(int64(query.Limit))
	}

	cursor, err := WithMetrics("find", "metrics_buckets", func() (*mongo.Cursor, error) {
		return r.collection.Find(ctx, filter, opts)
	})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var buckets []*analytics.MetricsBucket
	if err := cursor.All(ctx, &buckets); err != nil {
		return nil, err
	}

	return buckets, nil
}

// GetTopEventTypes retrieves the most common event types.
func (r *MetricsRepository) GetTopEventTypes(ctx context.Context, startTime, endTime time.Time, limit int) ([]analytics.EventTypeStat, error) {
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.M{
			"bucket_start": bson.M{
				"$gte": startTime,
				"$lte": endTime,
			},
		}}},
		{{Key: "$group", Value: bson.M{
			"_id":         "$event_type",
			"total_count": bson.M{"$sum": "$metrics.count"},
			"sum_latency": bson.M{"$sum": "$metrics.sum_latency_ms"},
			"error_count": bson.M{"$sum": "$metrics.error_count"},
		}}},
		{{Key: "$sort", Value: bson.M{"total_count": -1}}},
		{{Key: "$limit", Value: limit}},
	}

	cursor, err := WithMetrics("aggregate", "metrics_buckets", func() (*mongo.Cursor, error) {
		return r.collection.Aggregate(ctx, pipeline)
	})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var results []struct {
		EventType  string  `bson:"_id"`
		TotalCount int64   `bson:"total_count"`
		SumLatency float64 `bson:"sum_latency"`
		ErrorCount int64   `bson:"error_count"`
	}

	if err := cursor.All(ctx, &results); err != nil {
		return nil, err
	}

	stats := make([]analytics.EventTypeStat, len(results))
	for i, r := range results {
		var avgLatency float64
		if r.TotalCount > 0 {
			avgLatency = r.SumLatency / float64(r.TotalCount)
		}

		var errorRate float64
		if r.TotalCount > 0 {
			errorRate = float64(r.ErrorCount) / float64(r.TotalCount) * 100
		}

		stats[i] = analytics.EventTypeStat{
			EventType:    r.EventType,
			Count:        r.TotalCount,
			AvgLatencyMs: avgLatency,
			ErrorRate:    errorRate,
		}
	}

	return stats, nil
}

// GetTimeSeries retrieves time series data for a metric.
func (r *MetricsRepository) GetTimeSeries(ctx context.Context, query analytics.TimeSeriesQuery) (*analytics.TimeSeries, error) {
	filter := bson.M{
		"bucket_start": bson.M{
			"$gte": query.StartTime,
			"$lte": query.EndTime,
		},
	}

	if query.EventType != "" {
		filter["event_type"] = query.EventType
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "bucket_start", Value: 1}})

	cursor, err := WithMetrics("find", "metrics_buckets", func() (*mongo.Cursor, error) {
		return r.collection.Find(ctx, filter, opts)
	})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var buckets []*analytics.MetricsBucket
	if err := cursor.All(ctx, &buckets); err != nil {
		return nil, err
	}

	// Convert to time series
	points := make([]analytics.TimeSeriesPoint, len(buckets))
	for i, bucket := range buckets {
		var value float64
		switch query.MetricName {
		case "count":
			value = float64(bucket.Metrics.Count)
		case "avg_latency":
			value = bucket.Metrics.AvgLatencyMs()
		case "max_latency":
			value = bucket.Metrics.MaxLatencyMs
		case "min_latency":
			value = bucket.Metrics.MinLatencyMs
		case "error_rate":
			value = bucket.Metrics.ErrorRate()
		case "bytes":
			value = float64(bucket.Metrics.TotalBytes)
		default:
			value = float64(bucket.Metrics.Count)
		}

		points[i] = analytics.TimeSeriesPoint{
			Timestamp: bucket.BucketStart,
			Value:     value,
		}
	}

	return &analytics.TimeSeries{
		Name:       query.MetricName,
		Points:     points,
		Resolution: query.Resolution,
	}, nil
}

// IncrementBucket atomically increments metrics in a bucket.
func (r *MetricsRepository) IncrementBucket(ctx context.Context, eventType string, bucketStart time.Time, interval int, delta *analytics.AggregatedMetrics) error {
	filter := bson.M{
		"bucket_start": bucketStart,
		"event_type":   eventType,
		"interval":     interval,
	}

	update := bson.M{
		"$inc": bson.M{
			"metrics.count":          delta.Count,
			"metrics.sum_latency_ms": delta.SumLatencyMs,
			"metrics.total_bytes":    delta.TotalBytes,
			"metrics.error_count":    delta.ErrorCount,
		},
		"$min": bson.M{
			"metrics.min_latency_ms": delta.MinLatencyMs,
		},
		"$max": bson.M{
			"metrics.max_latency_ms": delta.MaxLatencyMs,
		},
		"$set": bson.M{
			"bucket_end": bucketStart.Add(time.Duration(interval) * time.Second),
			"updated_at": time.Now().UTC(),
		},
	}

	opts := options.Update().SetUpsert(true)

	_, err := WithMetrics("update_one", "metrics_buckets", func() (*mongo.UpdateResult, error) {
		return r.collection.UpdateOne(ctx, filter, update, opts)
	})

	return err
}

// DeleteOlderThan removes buckets older than the specified time.
func (r *MetricsRepository) DeleteOlderThan(ctx context.Context, before time.Time) (int64, error) {
	filter := bson.M{
		"bucket_start": bson.M{
			"$lt": before,
		},
	}

	result, err := WithMetrics("delete_many", "metrics_buckets", func() (*mongo.DeleteResult, error) {
		return r.collection.DeleteMany(ctx, filter)
	})
	if err != nil {
		return 0, err
	}

	return result.DeletedCount, nil
}
