// Package queue implements consumer groups for the event queue.
package queue

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/domain/event"
	"github.com/eventplatform/realtime-analytics/internal/pkg/logging"
	"github.com/eventplatform/realtime-analytics/internal/pkg/metrics"
	"go.uber.org/zap"
)

// Consumer represents a queue consumer.
type Consumer struct {
	mu sync.RWMutex

	queue *Queue
	group string
	opts  ConsumerOptions

	// Per-partition state
	offsets   map[int]int64
	offsetsMu sync.RWMutex

	// Event channel
	events chan *event.Event

	// Control
	running int32
	stopCh  chan struct{}
	wg      sync.WaitGroup

	logger *logging.Logger
}

// ConsumerOptions configures a consumer.
type ConsumerOptions struct {
	BatchSize       int           // Max events per poll
	PollInterval    time.Duration // Polling interval
	CommitInterval  time.Duration // Auto-commit interval
	AutoCommit      bool          // Enable auto-commit
	StartFromLatest bool          // Start from latest offset (vs earliest)
	BufferSize      int           // Channel buffer size
}

// DefaultConsumerOptions returns default consumer options.
func DefaultConsumerOptions() ConsumerOptions {
	return ConsumerOptions{
		BatchSize:       100,
		PollInterval:    10 * time.Millisecond,
		CommitInterval:  1 * time.Second,
		AutoCommit:      true,
		StartFromLatest: false,
		BufferSize:      1000,
	}
}

// NewConsumer creates a new consumer for the queue.
func NewConsumer(q *Queue, group string, opts ConsumerOptions) (*Consumer, error) {
	c := &Consumer{
		queue:   q,
		group:   group,
		opts:    opts,
		offsets: make(map[int]int64),
		events:  make(chan *event.Event, opts.BufferSize),
		stopCh:  make(chan struct{}),
		logger:  logging.Default().WithComponent("consumer").WithConsumerGroup(group),
	}

	// Initialize offsets
	for i := 0; i < q.NumPartitions(); i++ {
		if opts.StartFromLatest {
			part, _ := q.GetPartition(i)
			c.offsets[i] = part.CurrentOffset()
		} else {
			c.offsets[i] = 0
		}
	}

	return c, nil
}

// Start starts the consumer polling loop.
func (c *Consumer) Start() error {
	if !atomic.CompareAndSwapInt32(&c.running, 0, 1) {
		return fmt.Errorf("consumer already running")
	}

	c.logger.Info("starting consumer")

	// Start partition pollers
	for i := 0; i < c.queue.NumPartitions(); i++ {
		c.wg.Add(1)
		go c.pollPartition(i)
	}

	// Start auto-commit if enabled
	if c.opts.AutoCommit {
		c.wg.Add(1)
		go c.autoCommitLoop()
	}

	return nil
}

// Stop stops the consumer.
func (c *Consumer) Stop() error {
	if !atomic.CompareAndSwapInt32(&c.running, 1, 0) {
		return nil
	}

	c.logger.Info("stopping consumer")

	close(c.stopCh)
	c.wg.Wait()
	close(c.events)

	return nil
}

// Events returns the event channel.
func (c *Consumer) Events() <-chan *event.Event {
	return c.events
}

// Commit commits the current offsets.
func (c *Consumer) Commit() error {
	c.offsetsMu.RLock()
	defer c.offsetsMu.RUnlock()

	// In a real implementation, this would persist to MongoDB
	c.logger.Debug("committing offsets", zap.Any("offsets", c.offsets))

	return nil
}

// CommitOffset commits a specific offset for a partition.
func (c *Consumer) CommitOffset(partition int, offset int64) error {
	c.offsetsMu.Lock()
	c.offsets[partition] = offset
	c.offsetsMu.Unlock()

	return nil
}

// Seek seeks to a specific offset for a partition.
func (c *Consumer) Seek(partition int, offset int64) error {
	c.offsetsMu.Lock()
	c.offsets[partition] = offset
	c.offsetsMu.Unlock()

	c.logger.Info("seeked to offset",
		zap.Int("partition", partition),
		zap.Int64("offset", offset),
	)

	return nil
}

// SeekToBeginning seeks to the beginning of all partitions.
func (c *Consumer) SeekToBeginning() error {
	c.offsetsMu.Lock()
	for i := 0; i < c.queue.NumPartitions(); i++ {
		c.offsets[i] = 0
	}
	c.offsetsMu.Unlock()

	c.logger.Info("seeked to beginning")
	return nil
}

// SeekToEnd seeks to the end of all partitions.
func (c *Consumer) SeekToEnd() error {
	c.offsetsMu.Lock()
	for i := 0; i < c.queue.NumPartitions(); i++ {
		part, _ := c.queue.GetPartition(i)
		c.offsets[i] = part.CurrentOffset()
	}
	c.offsetsMu.Unlock()

	c.logger.Info("seeked to end")
	return nil
}

// Lag returns the total consumer lag across all partitions.
func (c *Consumer) Lag() int64 {
	var totalLag int64

	c.offsetsMu.RLock()
	for i := 0; i < c.queue.NumPartitions(); i++ {
		part, _ := c.queue.GetPartition(i)
		lag := part.CurrentOffset() - c.offsets[i]
		if lag > 0 {
			totalLag += lag
			metrics.ConsumerLag.WithLabelValues(c.group, fmt.Sprintf("%d", i)).Set(float64(lag))
		}
	}
	c.offsetsMu.RUnlock()

	return totalLag
}

func (c *Consumer) pollPartition(partition int) {
	defer c.wg.Done()

	ticker := time.NewTicker(c.opts.PollInterval)
	defer ticker.Stop()

	part, err := c.queue.GetPartition(partition)
	if err != nil {
		c.logger.Error("failed to get partition", zap.Int("partition", partition), zap.Error(err))
		return
	}

	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
			c.offsetsMu.RLock()
			currentOffset := c.offsets[partition]
			c.offsetsMu.RUnlock()

			events, err := part.Read(context.Background(), currentOffset+1, c.opts.BatchSize)
			if err != nil {
				c.logger.Error("failed to read from partition",
					zap.Int("partition", partition),
					zap.Error(err),
				)
				continue
			}

			for _, evt := range events {
				select {
				case <-c.stopCh:
					return
				case c.events <- evt:
					c.offsetsMu.Lock()
					if evt.Offset > c.offsets[partition] {
						c.offsets[partition] = evt.Offset
					}
					c.offsetsMu.Unlock()
				}
			}
		}
	}
}

func (c *Consumer) autoCommitLoop() {
	defer c.wg.Done()

	ticker := time.NewTicker(c.opts.CommitInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopCh:
			// Final commit before exit
			c.Commit()
			return
		case <-ticker.C:
			if err := c.Commit(); err != nil {
				c.logger.Error("auto-commit failed", zap.Error(err))
			}
		}
	}
}
