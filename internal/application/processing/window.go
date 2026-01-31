// Package processing implements window aggregations.
package processing

import (
	"sync"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/domain/event"
	"github.com/eventplatform/realtime-analytics/internal/pkg/logging"
	"go.uber.org/zap"
)

// WindowAggregator defines how to aggregate events in a window.
type WindowAggregator interface {
	// Add adds an event to the aggregation.
	Add(evt *event.Event)

	// Result returns the current aggregation result.
	Result() *WindowResult

	// Reset resets the aggregator for a new window.
	Reset()
}

// WindowResult contains the result of a window aggregation.
type WindowResult struct {
	WindowStart  time.Time              `json:"window_start"`
	WindowEnd    time.Time              `json:"window_end"`
	Count        int64                  `json:"count"`
	SumLatencyMs float64                `json:"sum_latency_ms"`
	MinLatencyMs float64                `json:"min_latency_ms"`
	MaxLatencyMs float64                `json:"max_latency_ms"`
	BytesTotal   int64                  `json:"bytes_total"`
	EventTypes   map[string]int64       `json:"event_types"`
	Custom       map[string]interface{} `json:"custom,omitempty"`
}

// TumblingWindow implements non-overlapping fixed windows.
type TumblingWindow struct {
	mu sync.Mutex

	name       string
	duration   time.Duration
	aggregator WindowAggregator

	windowStart time.Time
	windowEnd   time.Time

	logger *logging.Logger
}

// NewTumblingWindow creates a new tumbling window.
func NewTumblingWindow(name string, duration time.Duration, aggregator WindowAggregator) *TumblingWindow {
	now := time.Now().UTC()
	windowStart := now.Truncate(duration)

	return &TumblingWindow{
		name:        name,
		duration:    duration,
		aggregator:  aggregator,
		windowStart: windowStart,
		windowEnd:   windowStart.Add(duration),
		logger:      logging.Default().WithComponent("tumbling-window"),
	}
}

// Add adds an event to the current window.
func (tw *TumblingWindow) Add(evt *event.Event) {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	// Check if we need to advance the window
	now := time.Now().UTC()
	if now.After(tw.windowEnd) {
		tw.flushLocked()
		tw.advanceWindow(now)
	}

	tw.aggregator.Add(evt)
}

// FlushIfReady flushes the window if it's ready.
func (tw *TumblingWindow) FlushIfReady() *WindowResult {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	now := time.Now().UTC()
	if now.After(tw.windowEnd) {
		result := tw.flushLocked()
		tw.advanceWindow(now)
		return result
	}

	return nil
}

// ForceFlush forces a flush regardless of window timing.
func (tw *TumblingWindow) ForceFlush() *WindowResult {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	return tw.flushLocked()
}

func (tw *TumblingWindow) flushLocked() *WindowResult {
	result := tw.aggregator.Result()
	if result == nil {
		return nil
	}

	result.WindowStart = tw.windowStart
	result.WindowEnd = tw.windowEnd

	tw.logger.Debug("flushed tumbling window",
		zap.String("name", tw.name),
		zap.Time("start", tw.windowStart),
		zap.Time("end", tw.windowEnd),
		zap.Int64("count", result.Count),
	)

	tw.aggregator.Reset()
	return result
}

func (tw *TumblingWindow) advanceWindow(now time.Time) {
	tw.windowStart = now.Truncate(tw.duration)
	tw.windowEnd = tw.windowStart.Add(tw.duration)
}

// SlidingWindow implements overlapping windows.
type SlidingWindow struct {
	mu sync.Mutex

	name       string
	size       time.Duration
	slide      time.Duration
	aggregator WindowAggregator

	// Ring buffer of events
	events    []*timedEvent
	maxEvents int

	lastSlide time.Time

	logger *logging.Logger
}

type timedEvent struct {
	evt       *event.Event
	timestamp time.Time
}

// NewSlidingWindow creates a new sliding window.
func NewSlidingWindow(name string, size, slide time.Duration, aggregator WindowAggregator) *SlidingWindow {
	// Calculate max events based on expected throughput
	maxEvents := 100000

	return &SlidingWindow{
		name:       name,
		size:       size,
		slide:      slide,
		aggregator: aggregator,
		events:     make([]*timedEvent, 0, maxEvents),
		maxEvents:  maxEvents,
		lastSlide:  time.Now().UTC(),
		logger:     logging.Default().WithComponent("sliding-window"),
	}
}

// Add adds an event to the window.
func (sw *SlidingWindow) Add(evt *event.Event) {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	now := time.Now().UTC()

	// Add to buffer
	sw.events = append(sw.events, &timedEvent{
		evt:       evt,
		timestamp: now,
	})

	// Evict old events
	sw.evictOld(now)
}

// FlushIfReady flushes if a slide interval has passed.
func (sw *SlidingWindow) FlushIfReady() *WindowResult {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	now := time.Now().UTC()
	if now.Sub(sw.lastSlide) < sw.slide {
		return nil
	}

	return sw.computeResult(now)
}

// ForceFlush forces a flush.
func (sw *SlidingWindow) ForceFlush() *WindowResult {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	return sw.computeResult(time.Now().UTC())
}

func (sw *SlidingWindow) evictOld(now time.Time) {
	cutoff := now.Add(-sw.size)

	// Find first event to keep
	keepFrom := 0
	for i, te := range sw.events {
		if te.timestamp.After(cutoff) {
			keepFrom = i
			break
		}
	}

	if keepFrom > 0 {
		sw.events = sw.events[keepFrom:]
	}
}

func (sw *SlidingWindow) computeResult(now time.Time) *WindowResult {
	sw.evictOld(now)
	sw.lastSlide = now

	// Reset and re-add all events to aggregator
	sw.aggregator.Reset()
	for _, te := range sw.events {
		sw.aggregator.Add(te.evt)
	}

	result := sw.aggregator.Result()
	if result == nil {
		return nil
	}

	result.WindowStart = now.Add(-sw.size)
	result.WindowEnd = now

	sw.logger.Debug("flushed sliding window",
		zap.String("name", sw.name),
		zap.Int64("count", result.Count),
		zap.Int("buffer_size", len(sw.events)),
	)

	return result
}

// DefaultAggregator is a basic implementation of WindowAggregator.
type DefaultAggregator struct {
	count        int64
	sumLatencyMs float64
	minLatencyMs float64
	maxLatencyMs float64
	bytesTotal   int64
	eventTypes   map[string]int64
}

// NewDefaultAggregator creates a new default aggregator.
func NewDefaultAggregator() *DefaultAggregator {
	return &DefaultAggregator{
		eventTypes:   make(map[string]int64),
		minLatencyMs: -1,
	}
}

// Add adds an event to the aggregation.
func (a *DefaultAggregator) Add(evt *event.Event) {
	a.count++
	a.eventTypes[evt.Type]++
	a.bytesTotal += int64(evt.Size())

	// Extract latency if present in payload
	if latency, ok := evt.Payload["latency_ms"].(float64); ok {
		a.sumLatencyMs += latency
		if a.minLatencyMs < 0 || latency < a.minLatencyMs {
			a.minLatencyMs = latency
		}
		if latency > a.maxLatencyMs {
			a.maxLatencyMs = latency
		}
	}
}

// Result returns the aggregation result.
func (a *DefaultAggregator) Result() *WindowResult {
	if a.count == 0 {
		return nil
	}

	// Copy event types map
	eventTypes := make(map[string]int64)
	for k, v := range a.eventTypes {
		eventTypes[k] = v
	}

	return &WindowResult{
		Count:        a.count,
		SumLatencyMs: a.sumLatencyMs,
		MinLatencyMs: a.minLatencyMs,
		MaxLatencyMs: a.maxLatencyMs,
		BytesTotal:   a.bytesTotal,
		EventTypes:   eventTypes,
	}
}

// Reset resets the aggregator.
func (a *DefaultAggregator) Reset() {
	a.count = 0
	a.sumLatencyMs = 0
	a.minLatencyMs = -1
	a.maxLatencyMs = 0
	a.bytesTotal = 0
	a.eventTypes = make(map[string]int64)
}
