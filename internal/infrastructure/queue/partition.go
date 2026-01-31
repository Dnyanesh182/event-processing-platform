// Package queue implements a partitioned, durable event queue (mini-Kafka architecture).
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/domain/event"
	"github.com/eventplatform/realtime-analytics/internal/infrastructure/wal"
	"github.com/eventplatform/realtime-analytics/internal/pkg/logging"
	"github.com/eventplatform/realtime-analytics/internal/pkg/metrics"
	"go.uber.org/zap"
)

var (
	ErrQueueClosed      = errors.New("queue is closed")
	ErrPartitionClosed  = errors.New("partition is closed")
	ErrInvalidPartition = errors.New("invalid partition")
)

// Queue represents a partitioned event queue.
type Queue struct {
	mu sync.RWMutex

	partitions []*Partition
	numParts   int
	dataDir    string

	closed bool
	logger *logging.Logger
}

// Partition represents a single partition in the queue.
type Partition struct {
	mu sync.RWMutex

	id      int
	wal     *wal.WAL
	offset  int64
	dataDir string

	// In-memory buffer for recent events (hot path)
	buffer     []*event.Event
	bufferSize int
	bufferMu   sync.RWMutex

	closed bool
	logger *logging.Logger
}

// QueueOptions configures the queue.
type QueueOptions struct {
	DataDir       string
	NumPartitions int
	SegmentSizeMB int
	BufferSize    int // Per-partition in-memory buffer size
	SyncMode      wal.SyncMode
}

// DefaultQueueOptions returns default options.
func DefaultQueueOptions(dataDir string) QueueOptions {
	return QueueOptions{
		DataDir:       dataDir,
		NumPartitions: 8,
		SegmentSizeMB: 128,
		BufferSize:    10000,
		SyncMode:      wal.SyncBatch,
	}
}

// NewQueue creates a new partitioned queue.
func NewQueue(opts QueueOptions) (*Queue, error) {
	if err := os.MkdirAll(opts.DataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory: %w", err)
	}

	logger := logging.Default().WithComponent("queue")

	q := &Queue{
		partitions: make([]*Partition, opts.NumPartitions),
		numParts:   opts.NumPartitions,
		dataDir:    opts.DataDir,
		logger:     logger,
	}

	// Initialize partitions
	for i := 0; i < opts.NumPartitions; i++ {
		part, err := newPartition(i, opts)
		if err != nil {
			// Clean up already created partitions
			for j := 0; j < i; j++ {
				q.partitions[j].Close()
			}
			return nil, fmt.Errorf("failed to create partition %d: %w", i, err)
		}
		q.partitions[i] = part
	}

	logger.Info("queue initialized",
		zap.Int("partitions", opts.NumPartitions),
		zap.String("data_dir", opts.DataDir),
	)

	return q, nil
}

// Publish publishes an event to the queue.
func (q *Queue) Publish(ctx context.Context, evt *event.Event) error {
	q.mu.RLock()
	if q.closed {
		q.mu.RUnlock()
		return ErrQueueClosed
	}
	q.mu.RUnlock()

	// Determine partition
	partition := q.getPartition(evt)
	evt.Partition = partition

	return q.partitions[partition].Append(ctx, evt)
}

// PublishBatch publishes multiple events to the queue.
func (q *Queue) PublishBatch(ctx context.Context, events []*event.Event) error {
	q.mu.RLock()
	if q.closed {
		q.mu.RUnlock()
		return ErrQueueClosed
	}
	q.mu.RUnlock()

	// Group by partition
	byPartition := make(map[int][]*event.Event)
	for _, evt := range events {
		partition := q.getPartition(evt)
		evt.Partition = partition
		byPartition[partition] = append(byPartition[partition], evt)
	}

	// Append to each partition
	var firstErr error
	for partition, partEvents := range byPartition {
		for _, evt := range partEvents {
			if err := q.partitions[partition].Append(ctx, evt); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}

	return firstErr
}

// Subscribe creates a consumer for the queue.
func (q *Queue) Subscribe(group string, opts ConsumerOptions) (*Consumer, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	if q.closed {
		return nil, ErrQueueClosed
	}

	return NewConsumer(q, group, opts)
}

// GetPartition returns a specific partition.
func (q *Queue) GetPartition(id int) (*Partition, error) {
	if id < 0 || id >= q.numParts {
		return nil, ErrInvalidPartition
	}
	return q.partitions[id], nil
}

// NumPartitions returns the number of partitions.
func (q *Queue) NumPartitions() int {
	return q.numParts
}

// Close closes the queue and all partitions.
func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return nil
	}

	q.closed = true

	var firstErr error
	for _, part := range q.partitions {
		if err := part.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	q.logger.Info("queue closed")
	return firstErr
}

// getPartition determines the partition for an event using consistent hashing.
func (q *Queue) getPartition(evt *event.Event) int {
	// Use event ID for consistent partitioning
	h := fnv.New32a()
	h.Write([]byte(evt.ID))
	return int(h.Sum32() % uint32(q.numParts))
}

// Partition implementation

func newPartition(id int, opts QueueOptions) (*Partition, error) {
	partDir := filepath.Join(opts.DataDir, fmt.Sprintf("partition-%d", id))
	if err := os.MkdirAll(partDir, 0755); err != nil {
		return nil, err
	}

	walOpts := wal.Options{
		Dir:            filepath.Join(partDir, "wal"),
		MaxSegmentSize: int64(opts.SegmentSizeMB) * 1024 * 1024,
		SyncMode:       opts.SyncMode,
	}

	w, err := wal.New(walOpts)
	if err != nil {
		return nil, err
	}

	p := &Partition{
		id:         id,
		wal:        w,
		dataDir:    partDir,
		buffer:     make([]*event.Event, 0, opts.BufferSize),
		bufferSize: opts.BufferSize,
		logger:     logging.Default().WithComponent("partition").WithPartition(id),
	}

	// Recover offset from WAL
	if err := p.recoverOffset(); err != nil {
		w.Close()
		return nil, err
	}

	return p, nil
}

// Append appends an event to the partition.
func (p *Partition) Append(ctx context.Context, evt *event.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrPartitionClosed
	}

	// Set offset
	p.offset++
	evt.Offset = p.offset
	evt.ReceivedAt = time.Now().UTC()

	// Serialize event
	data, err := json.Marshal(evt)
	if err != nil {
		p.offset-- // Rollback
		return fmt.Errorf("failed to serialize event: %w", err)
	}

	// Write to WAL
	_, err = p.wal.Write(data)
	if err != nil {
		p.offset-- // Rollback
		return fmt.Errorf("failed to write to WAL: %w", err)
	}

	// Add to in-memory buffer
	p.bufferMu.Lock()
	if len(p.buffer) >= p.bufferSize {
		// Evict oldest entries
		p.buffer = p.buffer[len(p.buffer)/2:]
	}
	p.buffer = append(p.buffer, evt.Clone())
	p.bufferMu.Unlock()

	// Update metrics
	metrics.QueueDepth.WithLabelValues(fmt.Sprintf("%d", p.id)).Set(float64(p.offset))

	return nil
}

// Read reads events from the partition starting at an offset.
func (p *Partition) Read(ctx context.Context, fromOffset int64, maxCount int) ([]*event.Event, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return nil, ErrPartitionClosed
	}

	// Check buffer first
	p.bufferMu.RLock()
	if len(p.buffer) > 0 && p.buffer[0].Offset <= fromOffset {
		var events []*event.Event
		for _, evt := range p.buffer {
			if evt.Offset >= fromOffset {
				events = append(events, evt.Clone())
				if len(events) >= maxCount {
					break
				}
			}
		}
		if len(events) > 0 {
			p.bufferMu.RUnlock()
			return events, nil
		}
	}
	p.bufferMu.RUnlock()

	// Fall back to WAL
	var events []*event.Event
	err := p.wal.Iterate(uint64(fromOffset), func(seq uint64, timestamp uint64, data []byte) error {
		if len(events) >= maxCount {
			return nil // Stop iteration
		}

		var evt event.Event
		if err := json.Unmarshal(data, &evt); err != nil {
			p.logger.Warn("failed to unmarshal event", zap.Error(err))
			return nil // Skip corrupted events
		}

		if evt.Offset >= fromOffset {
			events = append(events, &evt)
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	return events, nil
}

// CurrentOffset returns the current (latest) offset.
func (p *Partition) CurrentOffset() int64 {
	return atomic.LoadInt64(&p.offset)
}

// Close closes the partition.
func (p *Partition) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil
	}

	p.closed = true
	return p.wal.Close()
}

func (p *Partition) recoverOffset() error {
	var maxOffset int64

	err := p.wal.Iterate(0, func(seq uint64, timestamp uint64, data []byte) error {
		var evt event.Event
		if err := json.Unmarshal(data, &evt); err != nil {
			return nil // Skip corrupted
		}

		if evt.Offset > maxOffset {
			maxOffset = evt.Offset
		}

		// Also populate buffer with recent events
		p.bufferMu.Lock()
		if len(p.buffer) < p.bufferSize {
			p.buffer = append(p.buffer, &evt)
		}
		p.bufferMu.Unlock()

		return nil
	})

	if err != nil {
		return err
	}

	p.offset = maxOffset
	p.logger.Info("recovered partition", zap.Int64("offset", p.offset))

	return nil
}
