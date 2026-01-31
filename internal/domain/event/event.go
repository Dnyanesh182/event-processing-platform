// Package event defines the core domain entities for events in the platform.
package event

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Event represents a domain event in the system.
type Event struct {
	// ID is a unique identifier for this event (UUID v7 for sortability)
	ID string `json:"id" bson:"event_id"`

	// Partition is the queue partition this event belongs to
	Partition int `json:"partition" bson:"partition"`

	// Offset is the monotonic offset within the partition
	Offset int64 `json:"offset" bson:"offset"`

	// Timestamp is the event time (when the event occurred)
	Timestamp time.Time `json:"timestamp" bson:"timestamp"`

	// ReceivedAt is the processing time (when the platform received it)
	ReceivedAt time.Time `json:"received_at" bson:"received_at"`

	// Type categorizes the event (e.g., "user.clicked", "order.created")
	Type string `json:"type" bson:"type"`

	// Source identifies the origin system
	Source string `json:"source" bson:"source"`

	// Payload contains the event-specific data
	Payload map[string]interface{} `json:"payload" bson:"payload"`

	// Metadata contains trace information and custom headers
	Metadata EventMetadata `json:"metadata" bson:"metadata"`
}

// EventMetadata contains additional context for an event.
type EventMetadata struct {
	TraceID       string            `json:"trace_id,omitempty" bson:"trace_id,omitempty"`
	SpanID        string            `json:"span_id,omitempty" bson:"span_id,omitempty"`
	CorrelationID string            `json:"correlation_id,omitempty" bson:"correlation_id,omitempty"`
	UserID        string            `json:"user_id,omitempty" bson:"user_id,omitempty"`
	SessionID     string            `json:"session_id,omitempty" bson:"session_id,omitempty"`
	Headers       map[string]string `json:"headers,omitempty" bson:"headers,omitempty"`
}

// NewEvent creates a new event with the given parameters.
func NewEvent(eventType, source string, payload map[string]interface{}) *Event {
	now := time.Now().UTC()
	return &Event{
		ID:         uuid.Must(uuid.NewV7()).String(),
		Timestamp:  now,
		ReceivedAt: now,
		Type:       eventType,
		Source:     source,
		Payload:    payload,
		Metadata:   EventMetadata{},
	}
}

// WithTimestamp sets a custom event timestamp.
func (e *Event) WithTimestamp(t time.Time) *Event {
	e.Timestamp = t.UTC()
	return e
}

// WithMetadata sets the event metadata.
func (e *Event) WithMetadata(meta EventMetadata) *Event {
	e.Metadata = meta
	return e
}

// Validate checks if the event is valid.
func (e *Event) Validate() error {
	if e.ID == "" {
		return ErrInvalidEventID
	}
	if e.Type == "" {
		return ErrInvalidEventType
	}
	if e.Source == "" {
		return ErrInvalidEventSource
	}
	return nil
}

// Size returns the approximate size of the event in bytes.
func (e *Event) Size() int {
	data, _ := json.Marshal(e)
	return len(data)
}

// Clone creates a deep copy of the event.
func (e *Event) Clone() *Event {
	payloadCopy := make(map[string]interface{})
	for k, v := range e.Payload {
		payloadCopy[k] = v
	}

	headersCopy := make(map[string]string)
	for k, v := range e.Metadata.Headers {
		headersCopy[k] = v
	}

	return &Event{
		ID:         e.ID,
		Partition:  e.Partition,
		Offset:     e.Offset,
		Timestamp:  e.Timestamp,
		ReceivedAt: e.ReceivedAt,
		Type:       e.Type,
		Source:     e.Source,
		Payload:    payloadCopy,
		Metadata: EventMetadata{
			TraceID:       e.Metadata.TraceID,
			SpanID:        e.Metadata.SpanID,
			CorrelationID: e.Metadata.CorrelationID,
			UserID:        e.Metadata.UserID,
			SessionID:     e.Metadata.SessionID,
			Headers:       headersCopy,
		},
	}
}

// EventBatch represents a batch of events for bulk processing.
type EventBatch struct {
	Events     []*Event  `json:"events"`
	BatchID    string    `json:"batch_id"`
	ReceivedAt time.Time `json:"received_at"`
}

// NewEventBatch creates a new event batch.
func NewEventBatch(events []*Event) *EventBatch {
	return &EventBatch{
		Events:     events,
		BatchID:    uuid.Must(uuid.NewV7()).String(),
		ReceivedAt: time.Now().UTC(),
	}
}

// Size returns the total number of events in the batch.
func (b *EventBatch) Size() int {
	return len(b.Events)
}

// TotalBytes returns the approximate total size of all events in bytes.
func (b *EventBatch) TotalBytes() int {
	total := 0
	for _, e := range b.Events {
		total += e.Size()
	}
	return total
}
