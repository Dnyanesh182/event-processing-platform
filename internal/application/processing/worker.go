// Package processing implements a worker pool and deduplication.
package processing

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/pkg/metrics"
)

// WorkerPool manages a pool of worker goroutines.
type WorkerPool struct {
	size    int
	taskCh  chan func()
	stopCh  chan struct{}
	wg      sync.WaitGroup
	running int32
	active  int64
}

// NewWorkerPool creates a new worker pool.
func NewWorkerPool(size int) *WorkerPool {
	return &WorkerPool{
		size:   size,
		taskCh: make(chan func(), size*10), // Buffer for bursts
		stopCh: make(chan struct{}),
	}
}

// Start starts the worker pool.
func (p *WorkerPool) Start() {
	if !atomic.CompareAndSwapInt32(&p.running, 0, 1) {
		return
	}

	for i := 0; i < p.size; i++ {
		p.wg.Add(1)
		go p.worker()
	}
}

// Stop stops the worker pool.
func (p *WorkerPool) Stop() {
	if !atomic.CompareAndSwapInt32(&p.running, 1, 0) {
		return
	}

	close(p.stopCh)
	p.wg.Wait()
}

// Submit submits a task to the pool.
func (p *WorkerPool) Submit(task func()) bool {
	select {
	case p.taskCh <- task:
		metrics.WorkerPoolQueuedTasks.Inc()
		return true
	default:
		return false
	}
}

// ActiveWorkers returns the number of currently active workers.
func (p *WorkerPool) ActiveWorkers() int {
	return int(atomic.LoadInt64(&p.active))
}

// QueuedTasks returns the number of queued tasks.
func (p *WorkerPool) QueuedTasks() int {
	return len(p.taskCh)
}

func (p *WorkerPool) worker() {
	defer p.wg.Done()

	for {
		select {
		case <-p.stopCh:
			return
		case task := <-p.taskCh:
			if task != nil {
				atomic.AddInt64(&p.active, 1)
				metrics.WorkerPoolQueuedTasks.Dec()
				task()
				atomic.AddInt64(&p.active, -1)
			}
		}
	}
}

// Deduplicator provides at-least-once delivery with deduplication.
type Deduplicator struct {
	mu     sync.RWMutex
	seen   map[string]time.Time
	ttl    time.Duration
	stopCh chan struct{}
}

// NewDeduplicator creates a new deduplicator.
func NewDeduplicator(ttl time.Duration) *Deduplicator {
	d := &Deduplicator{
		seen:   make(map[string]time.Time),
		ttl:    ttl,
		stopCh: make(chan struct{}),
	}

	// Start cleanup goroutine
	go d.cleanupLoop()

	return d
}

// IsDuplicate checks if an event ID is a duplicate.
func (d *Deduplicator) IsDuplicate(id string) bool {
	d.mu.RLock()
	_, exists := d.seen[id]
	d.mu.RUnlock()

	if exists {
		return true
	}

	// Mark as seen
	d.mu.Lock()
	d.seen[id] = time.Now()
	d.mu.Unlock()

	return false
}

// MarkSeen marks an ID as seen.
func (d *Deduplicator) MarkSeen(id string) {
	d.mu.Lock()
	d.seen[id] = time.Now()
	d.mu.Unlock()
}

// Clear clears all seen IDs.
func (d *Deduplicator) Clear() {
	d.mu.Lock()
	d.seen = make(map[string]time.Time)
	d.mu.Unlock()
}

// Size returns the number of tracked IDs.
func (d *Deduplicator) Size() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.seen)
}

// Stop stops the deduplicator.
func (d *Deduplicator) Stop() {
	close(d.stopCh)
}

func (d *Deduplicator) cleanupLoop() {
	ticker := time.NewTicker(d.ttl / 2)
	defer ticker.Stop()

	for {
		select {
		case <-d.stopCh:
			return
		case <-ticker.C:
			d.cleanup()
		}
	}
}

func (d *Deduplicator) cleanup() {
	d.mu.Lock()
	defer d.mu.Unlock()

	cutoff := time.Now().Add(-d.ttl)
	for id, seenAt := range d.seen {
		if seenAt.Before(cutoff) {
			delete(d.seen, id)
		}
	}
}
