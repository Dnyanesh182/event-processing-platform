// Package analytics defines repository interfaces for analytics persistence.
package analytics

import (
	"context"
	"time"
)

// MetricsRepository defines the interface for analytics data persistence.
type MetricsRepository interface {
	// SaveBucket persists or updates a metrics bucket.
	SaveBucket(ctx context.Context, bucket *MetricsBucket) error

	// GetBucket retrieves a specific metrics bucket.
	GetBucket(ctx context.Context, eventType string, bucketStart time.Time, interval int) (*MetricsBucket, error)

	// GetBuckets retrieves metrics buckets for a time range.
	GetBuckets(ctx context.Context, query MetricsQuery) ([]*MetricsBucket, error)

	// GetTopEventTypes retrieves the most common event types.
	GetTopEventTypes(ctx context.Context, startTime, endTime time.Time, limit int) ([]EventTypeStat, error)

	// GetTimeSeries retrieves time series data for a metric.
	GetTimeSeries(ctx context.Context, query TimeSeriesQuery) (*TimeSeries, error)

	// IncrementBucket atomically increments metrics in a bucket.
	IncrementBucket(ctx context.Context, eventType string, bucketStart time.Time, interval int, delta *AggregatedMetrics) error

	// DeleteOlderThan removes buckets older than the specified time.
	DeleteOlderThan(ctx context.Context, before time.Time) (int64, error)
}

// MetricsQuery defines parameters for metrics queries.
type MetricsQuery struct {
	EventTypes []string          // Filter by event types (empty = all)
	StartTime  time.Time         // Start of time range
	EndTime    time.Time         // End of time range
	Interval   int               // Bucket interval in seconds
	Dimensions map[string]string // Optional dimension filters
	Limit      int               // Maximum buckets to return
}

// TimeSeriesQuery defines parameters for time series queries.
type TimeSeriesQuery struct {
	MetricName string    // Name of the metric (count, avg_latency, etc.)
	EventType  string    // Optional event type filter
	StartTime  time.Time // Start of time range
	EndTime    time.Time // End of time range
	Resolution int       // Desired resolution in seconds
}

// RealTimeMetricsStore defines an interface for in-memory real-time metrics.
type RealTimeMetricsStore interface {
	// RecordEvent records a new event for real-time metrics.
	RecordEvent(eventType string, latencyMs float64, bytes int, isError bool)

	// GetCurrentThroughput returns the current throughput across all event types.
	GetCurrentThroughput() Throughput

	// GetThroughputByType returns throughput for a specific event type.
	GetThroughputByType(eventType string) Throughput

	// GetRecentThroughput returns throughput data for the last N seconds.
	GetRecentThroughput(seconds int) []Throughput

	// GetSystemMetrics returns current system metrics.
	GetSystemMetrics() SystemMetrics

	// GetDashboard returns a complete dashboard snapshot.
	GetDashboard() *Dashboard
}
