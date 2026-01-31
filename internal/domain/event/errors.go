// Package event defines domain errors for event handling.
package event

import "errors"

var (
	// ErrInvalidEventID is returned when an event has an invalid or empty ID.
	ErrInvalidEventID = errors.New("invalid event ID")

	// ErrInvalidEventType is returned when an event has an invalid or empty type.
	ErrInvalidEventType = errors.New("invalid event type")

	// ErrInvalidEventSource is returned when an event has an invalid or empty source.
	ErrInvalidEventSource = errors.New("invalid event source")

	// ErrEventNotFound is returned when an event cannot be found.
	ErrEventNotFound = errors.New("event not found")

	// ErrDuplicateEvent is returned when attempting to ingest a duplicate event.
	ErrDuplicateEvent = errors.New("duplicate event")

	// ErrPartitionFull is returned when a partition cannot accept more events.
	ErrPartitionFull = errors.New("partition full")

	// ErrInvalidOffset is returned when an invalid offset is specified.
	ErrInvalidOffset = errors.New("invalid offset")

	// ErrOffsetOutOfRange is returned when the requested offset is beyond available data.
	ErrOffsetOutOfRange = errors.New("offset out of range")

	// ErrQueueClosed is returned when operations are attempted on a closed queue.
	ErrQueueClosed = errors.New("queue is closed")

	// ErrBatchTooLarge is returned when a batch exceeds the maximum allowed size.
	ErrBatchTooLarge = errors.New("batch too large")

	// ErrPayloadTooLarge is returned when an event payload exceeds the maximum allowed size.
	ErrPayloadTooLarge = errors.New("payload too large")
)
