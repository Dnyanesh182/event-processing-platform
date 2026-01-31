// Package http provides request and response types for the HTTP API.
package http

import (
	"time"

	"github.com/eventplatform/realtime-analytics/internal/domain/auth"
	"github.com/eventplatform/realtime-analytics/internal/domain/event"
)

// AuthService defines the authentication service interface.
type AuthService interface {
	ValidateJWT(token string) (*auth.AuthContext, error)
	ValidateAPIKey(key string) (*auth.AuthContext, error)
}

// IngestEventRequest is the request body for single event ingestion.
type IngestEventRequest struct {
	Type      string                 `json:"type"`
	Source    string                 `json:"source"`
	Payload   map[string]interface{} `json:"payload"`
	Timestamp *time.Time             `json:"timestamp,omitempty"`
	Metadata  *event.EventMetadata   `json:"metadata,omitempty"`
}

// IngestEventResponse is the response for event ingestion.
type IngestEventResponse struct {
	EventID   string `json:"event_id"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
}

// IngestBatchRequest is the request body for batch event ingestion.
type IngestBatchRequest struct {
	Events []IngestEventRequest `json:"events"`
}

// IngestBatchResponse is the response for batch ingestion.
type IngestBatchResponse struct {
	Accepted int   `json:"accepted"`
	Latency  int64 `json:"latency_ms"`
}

// QueryEventsResponse is the response for event queries.
type QueryEventsResponse struct {
	Events []*event.Event `json:"events"`
	Count  int            `json:"count"`
	Limit  int            `json:"limit"`
	Offset int            `json:"offset"`
}

// ErrorResponse represents an API error.
type ErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

// ThroughputResponse contains throughput metrics.
type ThroughputResponse struct {
	Timestamp    time.Time `json:"timestamp"`
	EventsPerSec float64   `json:"events_per_sec"`
	BytesPerSec  float64   `json:"bytes_per_sec"`
	Partition    int       `json:"partition,omitempty"`
	EventType    string    `json:"event_type,omitempty"`
}

// MetricsResponse contains aggregated metrics.
type MetricsResponse struct {
	StartTime    time.Time `json:"start_time"`
	EndTime      time.Time `json:"end_time"`
	TotalEvents  int64     `json:"total_events"`
	AvgLatencyMs float64   `json:"avg_latency_ms"`
	P95LatencyMs float64   `json:"p95_latency_ms"`
	P99LatencyMs float64   `json:"p99_latency_ms"`
	ErrorRate    float64   `json:"error_rate"`
	TotalBytes   int64     `json:"total_bytes"`
}

// TimeSeriesResponse contains time series data.
type TimeSeriesResponse struct {
	Metric     string            `json:"metric"`
	Resolution int               `json:"resolution"`
	Points     []TimeSeriesPoint `json:"points"`
}

// TimeSeriesPoint represents a single data point.
type TimeSeriesPoint struct {
	Timestamp time.Time `json:"timestamp"`
	Value     float64   `json:"value"`
}

// SystemStatsResponse contains system statistics.
type SystemStatsResponse struct {
	Timestamp              time.Time `json:"timestamp"`
	QueueDepth             int64     `json:"queue_depth"`
	Partitions             int       `json:"partitions"`
	ActiveWorkers          int       `json:"active_workers"`
	PendingTasks           int       `json:"pending_tasks"`
	ConsumerLag            int64     `json:"consumer_lag"`
	MemoryUsageMB          float64   `json:"memory_usage_mb"`
	GoroutineCount         int       `json:"goroutine_count"`
	MongoConnectionsActive int       `json:"mongo_connections_active"`
}

// LoginRequest is the request body for user login.
type LoginRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

// LoginResponse is the response for successful login.
type LoginResponse struct {
	AccessToken  string    `json:"access_token"`
	RefreshToken string    `json:"refresh_token"`
	ExpiresAt    time.Time `json:"expires_at"`
	User         UserInfo  `json:"user"`
}

// UserInfo contains user information in responses.
type UserInfo struct {
	ID    string    `json:"id"`
	Email string    `json:"email"`
	Name  string    `json:"name"`
	Role  auth.Role `json:"role"`
}

// CreateAPIKeyRequest is the request body for creating an API key.
type CreateAPIKeyRequest struct {
	Name      string   `json:"name"`
	Scopes    []string `json:"scopes"`
	ExpiresIn int      `json:"expires_in_days,omitempty"`
	RateLimit int      `json:"rate_limit,omitempty"`
}

// CreateAPIKeyResponse is the response for API key creation.
type CreateAPIKeyResponse struct {
	Key       string    `json:"key"` // Only shown once
	KeyPrefix string    `json:"key_prefix"`
	Name      string    `json:"name"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
}
