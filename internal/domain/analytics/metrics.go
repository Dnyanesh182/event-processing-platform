// Package analytics defines domain entities for analytics and aggregations.
package analytics

import (
	"time"
)

// MetricsBucket represents a time-bucketed aggregation of events.
type MetricsBucket struct {
	// ID is the unique identifier for this bucket
	ID string `json:"id" bson:"_id,omitempty"`

	// BucketStart is the start time of this bucket (aligned to interval)
	BucketStart time.Time `json:"bucket_start" bson:"bucket_start"`

	// BucketEnd is the end time of this bucket
	BucketEnd time.Time `json:"bucket_end" bson:"bucket_end"`

	// Interval is the bucket duration in seconds
	Interval int `json:"interval" bson:"interval"`

	// EventType is the type of events aggregated
	EventType string `json:"event_type" bson:"event_type"`

	// Dimensions contains grouping dimensions
	Dimensions map[string]string `json:"dimensions" bson:"dimensions"`

	// Metrics contains the aggregated values
	Metrics AggregatedMetrics `json:"metrics" bson:"metrics"`

	// UpdatedAt is the last update time
	UpdatedAt time.Time `json:"updated_at" bson:"updated_at"`
}

// AggregatedMetrics contains statistical aggregations.
type AggregatedMetrics struct {
	// Count is the number of events
	Count int64 `json:"count" bson:"count"`

	// SumLatencyMs is the sum of latencies for average calculation
	SumLatencyMs float64 `json:"sum_latency_ms" bson:"sum_latency_ms"`

	// MinLatencyMs is the minimum latency observed
	MinLatencyMs float64 `json:"min_latency_ms" bson:"min_latency_ms"`

	// MaxLatencyMs is the maximum latency observed
	MaxLatencyMs float64 `json:"max_latency_ms" bson:"max_latency_ms"`

	// P50LatencyMs is the 50th percentile (approximate)
	P50LatencyMs float64 `json:"p50_latency_ms" bson:"p50_latency_ms"`

	// P95LatencyMs is the 95th percentile (approximate)
	P95LatencyMs float64 `json:"p95_latency_ms" bson:"p95_latency_ms"`

	// P99LatencyMs is the 99th percentile (approximate)
	P99LatencyMs float64 `json:"p99_latency_ms" bson:"p99_latency_ms"`

	// DistinctUsers is the approximate distinct user count (HyperLogLog)
	DistinctUsers int64 `json:"distinct_users" bson:"distinct_users"`

	// TotalBytes is the sum of event payload sizes
	TotalBytes int64 `json:"total_bytes" bson:"total_bytes"`

	// ErrorCount is the number of events with error status
	ErrorCount int64 `json:"error_count" bson:"error_count"`
}

// AvgLatencyMs calculates the average latency.
func (m *AggregatedMetrics) AvgLatencyMs() float64 {
	if m.Count == 0 {
		return 0
	}
	return m.SumLatencyMs / float64(m.Count)
}

// ErrorRate calculates the error rate as a percentage.
func (m *AggregatedMetrics) ErrorRate() float64 {
	if m.Count == 0 {
		return 0
	}
	return float64(m.ErrorCount) / float64(m.Count) * 100
}

// Throughput represents real-time throughput metrics.
type Throughput struct {
	Timestamp    time.Time `json:"timestamp"`
	EventsPerSec float64   `json:"events_per_sec"`
	BytesPerSec  float64   `json:"bytes_per_sec"`
	Partition    int       `json:"partition"`
	EventType    string    `json:"event_type,omitempty"`
}

// SystemMetrics represents system-level health metrics.
type SystemMetrics struct {
	Timestamp              time.Time `json:"timestamp"`
	QueueDepth             int64     `json:"queue_depth"`
	ConsumerLag            int64     `json:"consumer_lag"`
	ActiveWorkers          int       `json:"active_workers"`
	PendingTasks           int       `json:"pending_tasks"`
	MemoryUsageMB          float64   `json:"memory_usage_mb"`
	GoroutineCount         int       `json:"goroutine_count"`
	MongoConnectionsActive int       `json:"mongo_connections_active"`
}

// TimeSeriesPoint represents a single point in a time series.
type TimeSeriesPoint struct {
	Timestamp time.Time `json:"timestamp"`
	Value     float64   `json:"value"`
}

// TimeSeries represents a sequence of time-series data points.
type TimeSeries struct {
	Name       string            `json:"name"`
	Labels     map[string]string `json:"labels,omitempty"`
	Points     []TimeSeriesPoint `json:"points"`
	Resolution int               `json:"resolution"` // Seconds between points
}

// Dashboard represents a collection of metrics for the UI.
type Dashboard struct {
	GeneratedAt     time.Time       `json:"generated_at"`
	Throughput      Throughput      `json:"throughput"`
	SystemMetrics   SystemMetrics   `json:"system_metrics"`
	TopEventTypes   []EventTypeStat `json:"top_event_types"`
	RecentErrors    []ErrorSummary  `json:"recent_errors"`
	LatencyTrend    TimeSeries      `json:"latency_trend"`
	ThroughputTrend TimeSeries      `json:"throughput_trend"`
}

// EventTypeStat represents statistics for a specific event type.
type EventTypeStat struct {
	EventType    string  `json:"event_type"`
	Count        int64   `json:"count"`
	AvgLatencyMs float64 `json:"avg_latency_ms"`
	ErrorRate    float64 `json:"error_rate"`
}

// ErrorSummary represents a summary of errors.
type ErrorSummary struct {
	EventType string    `json:"event_type"`
	ErrorMsg  string    `json:"error_msg"`
	Count     int64     `json:"count"`
	LastSeen  time.Time `json:"last_seen"`
}
