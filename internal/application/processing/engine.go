// Package processing implements the stream processing engine.
package processing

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

// ProcessorFunc is a function that processes an event.
type ProcessorFunc func(ctx context.Context, evt *event.Event) error

// Engine is the stream processing engine.
type Engine struct {
	mu sync.RWMutex

	workers    int
	inputChan  chan *event.Event
	processor  ProcessorFunc
	workerPool *WorkerPool

	// Window managers
	tumblingWindows map[string]*TumblingWindow
	slidingWindows  map[string]*SlidingWindow
	windowsMu       sync.RWMutex

	// Deduplication
	deduper *Deduplicator

	// Backpressure
	backpressure *BackpressureController

	// State
	running int32
	stopCh  chan struct{}
	wg      sync.WaitGroup

	logger *logging.Logger
}

// EngineOptions configures the processing engine.
type EngineOptions struct {
	Workers             int
	InputBufferSize     int
	EnableDeduplication bool
	DeduplicationTTL    time.Duration
	BackpressureConfig  BackpressureConfig
}

// DefaultEngineOptions returns default engine options.
func DefaultEngineOptions() EngineOptions {
	return EngineOptions{
		Workers:             16,
		InputBufferSize:     10000,
		EnableDeduplication: true,
		DeduplicationTTL:    5 * time.Minute,
		BackpressureConfig:  DefaultBackpressureConfig(),
	}
}

// NewEngine creates a new processing engine.
func NewEngine(opts EngineOptions, processor ProcessorFunc) *Engine {
	e := &Engine{
		workers:         opts.Workers,
		inputChan:       make(chan *event.Event, opts.InputBufferSize),
		processor:       processor,
		tumblingWindows: make(map[string]*TumblingWindow),
		slidingWindows:  make(map[string]*SlidingWindow),
		stopCh:          make(chan struct{}),
		logger:          logging.Default().WithComponent("engine"),
	}

	if opts.EnableDeduplication {
		e.deduper = NewDeduplicator(opts.DeduplicationTTL)
	}

	e.backpressure = NewBackpressureController(opts.BackpressureConfig)
	e.workerPool = NewWorkerPool(opts.Workers)

	return e
}

// Start starts the processing engine.
func (e *Engine) Start() error {
	if !atomic.CompareAndSwapInt32(&e.running, 0, 1) {
		return fmt.Errorf("engine already running")
	}

	e.logger.Info("starting processing engine", zap.Int("workers", e.workers))

	// Start worker pool
	e.workerPool.Start()

	// Start processor goroutines
	for i := 0; i < e.workers; i++ {
		e.wg.Add(1)
		go e.processorLoop(i)
	}

	// Start window flush loops
	e.wg.Add(1)
	go e.windowFlushLoop()

	metrics.WorkerPoolSize.Set(float64(e.workers))

	return nil
}

// Stop stops the processing engine.
func (e *Engine) Stop() error {
	if !atomic.CompareAndSwapInt32(&e.running, 1, 0) {
		return nil
	}

	e.logger.Info("stopping processing engine")

	close(e.stopCh)
	e.wg.Wait()
	e.workerPool.Stop()

	// Flush all windows
	e.flushAllWindows()

	if e.deduper != nil {
		e.deduper.Stop()
	}

	return nil
}

// Submit submits an event for processing.
func (e *Engine) Submit(evt *event.Event) error {
	if atomic.LoadInt32(&e.running) == 0 {
		return fmt.Errorf("engine not running")
	}

	// Apply backpressure
	if e.backpressure.ShouldBlock() {
		e.backpressure.Wait()
	}

	// Check for duplicate
	if e.deduper != nil && e.deduper.IsDuplicate(evt.ID) {
		metrics.EventsProcessedTotal.WithLabelValues(evt.Type, "duplicate").Inc()
		return nil
	}

	select {
	case e.inputChan <- evt:
		e.backpressure.RecordSubmit()
		return nil
	default:
		metrics.EventsProcessedTotal.WithLabelValues(evt.Type, "dropped").Inc()
		return fmt.Errorf("input buffer full")
	}
}

// SubmitBatch submits multiple events for processing.
func (e *Engine) SubmitBatch(events []*event.Event) error {
	for _, evt := range events {
		if err := e.Submit(evt); err != nil {
			return err
		}
	}
	return nil
}

// RegisterTumblingWindow registers a tumbling window aggregation.
func (e *Engine) RegisterTumblingWindow(name string, duration time.Duration, aggregator WindowAggregator) {
	e.windowsMu.Lock()
	defer e.windowsMu.Unlock()

	e.tumblingWindows[name] = NewTumblingWindow(name, duration, aggregator)
	e.logger.Info("registered tumbling window",
		zap.String("name", name),
		zap.Duration("duration", duration),
	)
}

// RegisterSlidingWindow registers a sliding window aggregation.
func (e *Engine) RegisterSlidingWindow(name string, size, slide time.Duration, aggregator WindowAggregator) {
	e.windowsMu.Lock()
	defer e.windowsMu.Unlock()

	e.slidingWindows[name] = NewSlidingWindow(name, size, slide, aggregator)
	e.logger.Info("registered sliding window",
		zap.String("name", name),
		zap.Duration("size", size),
		zap.Duration("slide", slide),
	)
}

// GetQueueDepth returns the current input queue depth.
func (e *Engine) GetQueueDepth() int {
	return len(e.inputChan)
}

// GetStats returns engine statistics.
func (e *Engine) GetStats() EngineStats {
	return EngineStats{
		QueueDepth:    len(e.inputChan),
		QueueCapacity: cap(e.inputChan),
		ActiveWorkers: e.workerPool.ActiveWorkers(),
	}
}

// EngineStats contains engine statistics.
type EngineStats struct {
	QueueDepth    int
	QueueCapacity int
	ActiveWorkers int
}

func (e *Engine) processorLoop(workerID int) {
	defer e.wg.Done()

	for {
		select {
		case <-e.stopCh:
			return
		case evt := <-e.inputChan:
			if evt == nil {
				continue
			}

			startTime := time.Now()
			metrics.WorkerPoolActiveWorkers.Inc()

			ctx := context.Background()

			// Process through registered windows
			e.windowsMu.RLock()
			for _, tw := range e.tumblingWindows {
				tw.Add(evt)
			}
			for _, sw := range e.slidingWindows {
				sw.Add(evt)
			}
			e.windowsMu.RUnlock()

			// Call processor function
			if err := e.processor(ctx, evt); err != nil {
				e.logger.Error("event processing failed",
					zap.String("event_id", evt.ID),
					zap.Error(err),
				)
				metrics.EventsProcessedTotal.WithLabelValues(evt.Type, "error").Inc()
			} else {
				metrics.EventsProcessedTotal.WithLabelValues(evt.Type, "success").Inc()
			}

			latency := time.Since(startTime)
			metrics.EventProcessingLatency.WithLabelValues(evt.Type).Observe(latency.Seconds())
			metrics.WorkerPoolActiveWorkers.Dec()

			e.backpressure.RecordComplete()
		}
	}
}

func (e *Engine) windowFlushLoop() {
	defer e.wg.Done()

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-e.stopCh:
			return
		case <-ticker.C:
			e.flushReadyWindows()
		}
	}
}

func (e *Engine) flushReadyWindows() {
	e.windowsMu.RLock()
	defer e.windowsMu.RUnlock()

	for _, tw := range e.tumblingWindows {
		if results := tw.FlushIfReady(); results != nil {
			metrics.WindowAggregationsTotal.WithLabelValues("tumbling").Inc()
			metrics.WindowEventsProcessed.WithLabelValues("tumbling").Add(float64(results.Count))
		}
	}

	for _, sw := range e.slidingWindows {
		if results := sw.FlushIfReady(); results != nil {
			metrics.WindowAggregationsTotal.WithLabelValues("sliding").Inc()
			metrics.WindowEventsProcessed.WithLabelValues("sliding").Add(float64(results.Count))
		}
	}
}

func (e *Engine) flushAllWindows() {
	e.windowsMu.RLock()
	defer e.windowsMu.RUnlock()

	for _, tw := range e.tumblingWindows {
		tw.ForceFlush()
	}

	for _, sw := range e.slidingWindows {
		sw.ForceFlush()
	}
}
