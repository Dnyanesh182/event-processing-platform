// Package event defines repository interfaces for event storage.
package event

import (
	"context"
)

// Repository defines the interface for event persistence.
type Repository interface {
	// Save persists a single event.
	Save(ctx context.Context, event *Event) error

	// SaveBatch persists multiple events atomically.
	SaveBatch(ctx context.Context, events []*Event) error

	// FindByID retrieves an event by its ID.
	FindByID(ctx context.Context, id string) (*Event, error)

	// FindByPartitionAndOffset retrieves an event by partition and offset.
	FindByPartitionAndOffset(ctx context.Context, partition int, offset int64) (*Event, error)

	// FindByTimeRange retrieves events within a time range.
	FindByTimeRange(ctx context.Context, query TimeRangeQuery) ([]*Event, error)

	// FindByType retrieves events of a specific type within a time range.
	FindByType(ctx context.Context, query TypeQuery) ([]*Event, error)

	// Count returns the total number of events matching criteria.
	Count(ctx context.Context, query CountQuery) (int64, error)

	// GetLatestOffset returns the latest offset for a partition.
	GetLatestOffset(ctx context.Context, partition int) (int64, error)

	// Delete removes events older than the specified time (for TTL).
	DeleteOlderThan(ctx context.Context, before int64) (int64, error)
}

// TimeRangeQuery defines parameters for time-range queries.
type TimeRangeQuery struct {
	StartTime   int64  // Unix timestamp in milliseconds
	EndTime     int64  // Unix timestamp in milliseconds
	Partition   *int   // Optional partition filter
	Source      string // Optional source filter
	Limit       int    // Maximum results
	Offset      int    // Pagination offset
	OrderByDesc bool   // Order by timestamp descending
}

// TypeQuery defines parameters for type-based queries.
type TypeQuery struct {
	EventType string // Required event type
	StartTime int64  // Unix timestamp in milliseconds
	EndTime   int64  // Unix timestamp in milliseconds
	Source    string // Optional source filter
	Limit     int    // Maximum results
	Offset    int    // Pagination offset
}

// CountQuery defines parameters for count queries.
type CountQuery struct {
	EventType string // Optional event type filter
	Source    string // Optional source filter
	StartTime int64  // Unix timestamp in milliseconds
	EndTime   int64  // Unix timestamp in milliseconds
}

// OffsetRepository defines the interface for consumer offset management.
type OffsetRepository interface {
	// GetOffset retrieves the committed offset for a consumer group and partition.
	GetOffset(ctx context.Context, group string, partition int) (int64, error)

	// SetOffset commits an offset for a consumer group and partition.
	SetOffset(ctx context.Context, group string, partition int, offset int64) error

	// GetAllOffsets retrieves all committed offsets for a consumer group.
	GetAllOffsets(ctx context.Context, group string) (map[int]int64, error)

	// DeleteOffsets removes all offsets for a consumer group.
	DeleteOffsets(ctx context.Context, group string) error
}
