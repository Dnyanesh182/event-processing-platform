// Package metrics provides Prometheus metrics for the event processing platform.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Event ingestion metrics
	EventsIngestedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "events_ingested_total",
			Help: "Total number of events ingested",
		},
		[]string{"event_type", "source", "status"},
	)

	EventIngestionLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "event_ingestion_latency_seconds",
			Help:    "Latency of event ingestion in seconds",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 15), // 0.1ms to 3.2s
		},
		[]string{"event_type"},
	)

	// Event processing metrics
	EventsProcessedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "events_processed_total",
			Help: "Total number of events processed",
		},
		[]string{"event_type", "status"},
	)

	EventProcessingLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "event_processing_latency_seconds",
			Help:    "Latency of event processing in seconds",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 12), // 1ms to 4s
		},
		[]string{"event_type"},
	)

	// Queue metrics
	QueueDepth = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "queue_depth",
			Help: "Current depth of the event queue",
		},
		[]string{"partition"},
	)

	QueueSegments = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "queue_segments_total",
			Help: "Total number of segments in the queue",
		},
		[]string{"partition"},
	)

	ConsumerLag = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "consumer_lag",
			Help: "Consumer lag in number of events",
		},
		[]string{"consumer_group", "partition"},
	)

	// WAL metrics
	WALWritesTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "wal_writes_total",
			Help: "Total number of WAL write operations",
		},
	)

	WALWriteLatency = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "wal_write_latency_seconds",
			Help:    "Latency of WAL write operations in seconds",
			Buckets: prometheus.ExponentialBuckets(0.00001, 2, 15), // 10μs to 320ms
		},
	)

	WALSyncLatency = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "wal_sync_latency_seconds",
			Help:    "Latency of WAL fsync operations in seconds",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 12), // 0.1ms to 400ms
		},
	)

	// MongoDB metrics
	MongoDBOperationsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mongodb_operations_total",
			Help: "Total number of MongoDB operations",
		},
		[]string{"operation", "collection", "status"},
	)

	MongoDBOperationLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mongodb_operation_latency_seconds",
			Help:    "Latency of MongoDB operations in seconds",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 14), // 0.1ms to 1.6s
		},
		[]string{"operation", "collection"},
	)

	MongoDBConnectionsActive = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "mongodb_connections_active",
			Help: "Number of active MongoDB connections",
		},
	)

	// Window aggregation metrics
	WindowAggregationsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "window_aggregations_total",
			Help: "Total number of window aggregations performed",
		},
		[]string{"window_type"}, // tumbling, sliding
	)

	WindowEventsProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "window_events_processed_total",
			Help: "Total number of events processed in windows",
		},
		[]string{"window_type"},
	)

	// Authentication metrics
	AuthRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "auth_requests_total",
			Help: "Total number of authentication requests",
		},
		[]string{"auth_type", "status"}, // jwt/api_key, success/failure
	)

	// HTTP metrics
	HTTPRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total number of HTTP requests",
		},
		[]string{"method", "path", "status_code"},
	)

	HTTPRequestLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_latency_seconds",
			Help:    "Latency of HTTP requests in seconds",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 12), // 1ms to 4s
		},
		[]string{"method", "path"},
	)

	// gRPC metrics
	GRPCRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "grpc_requests_total",
			Help: "Total number of gRPC requests",
		},
		[]string{"method", "status"},
	)

	GRPCRequestLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "grpc_request_latency_seconds",
			Help:    "Latency of gRPC requests in seconds",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 12), // 1ms to 4s
		},
		[]string{"method"},
	)

	// Worker pool metrics
	WorkerPoolSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "worker_pool_size",
			Help: "Current size of the worker pool",
		},
	)

	WorkerPoolActiveWorkers = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "worker_pool_active_workers",
			Help: "Number of currently active workers",
		},
	)

	WorkerPoolQueuedTasks = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "worker_pool_queued_tasks",
			Help: "Number of tasks waiting in the worker pool queue",
		},
	)
)
