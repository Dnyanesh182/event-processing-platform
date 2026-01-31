// Package processing implements backpressure control for the stream processing engine.
package processing

import (
	"sync"
	"sync/atomic"
	"time"
)

// BackpressureController manages flow control to prevent overwhelming downstream systems.
type BackpressureController struct {
	config BackpressureConfig

	// Tracking
	inFlight   int64
	submitted  int64
	completed  int64
	lastUpdate time.Time

	// Rate calculation
	rateWindow []ratePoint
	rateMu     sync.Mutex

	// Blocking
	blockCh chan struct{}
	blocked int32
}

// BackpressureConfig configures backpressure behavior.
type BackpressureConfig struct {
	// MaxInFlight is the maximum number of events in flight before blocking
	MaxInFlight int64

	// HighWaterMark is the threshold to start applying backpressure (0.0 - 1.0)
	HighWaterMark float64

	// LowWaterMark is the threshold to release backpressure (0.0 - 1.0)
	LowWaterMark float64

	// MaxRatePerSecond is the maximum processing rate (0 = unlimited)
	MaxRatePerSecond int64

	// BlockTimeout is how long to wait before dropping events
	BlockTimeout time.Duration
}

// DefaultBackpressureConfig returns default backpressure settings.
func DefaultBackpressureConfig() BackpressureConfig {
	return BackpressureConfig{
		MaxInFlight:      10000,
		HighWaterMark:    0.8,
		LowWaterMark:     0.5,
		MaxRatePerSecond: 0, // Unlimited
		BlockTimeout:     5 * time.Second,
	}
}

type ratePoint struct {
	timestamp time.Time
	count     int64
}

// NewBackpressureController creates a new backpressure controller.
func NewBackpressureController(config BackpressureConfig) *BackpressureController {
	return &BackpressureController{
		config:     config,
		rateWindow: make([]ratePoint, 0, 60),
		blockCh:    make(chan struct{}),
	}
}

// RecordSubmit records an event submission.
func (b *BackpressureController) RecordSubmit() {
	atomic.AddInt64(&b.inFlight, 1)
	atomic.AddInt64(&b.submitted, 1)
}

// RecordComplete records an event completion.
func (b *BackpressureController) RecordComplete() {
	current := atomic.AddInt64(&b.inFlight, -1)
	atomic.AddInt64(&b.completed, 1)

	// Check if we should unblock
	if atomic.LoadInt32(&b.blocked) == 1 {
		threshold := int64(float64(b.config.MaxInFlight) * b.config.LowWaterMark)
		if current <= threshold {
			b.unblock()
		}
	}

	// Update rate tracking
	b.rateMu.Lock()
	now := time.Now()
	b.rateWindow = append(b.rateWindow, ratePoint{timestamp: now, count: 1})

	// Trim old entries
	cutoff := now.Add(-time.Second)
	for len(b.rateWindow) > 0 && b.rateWindow[0].timestamp.Before(cutoff) {
		b.rateWindow = b.rateWindow[1:]
	}
	b.rateMu.Unlock()
}

// ShouldBlock returns true if submission should block.
func (b *BackpressureController) ShouldBlock() bool {
	inFlight := atomic.LoadInt64(&b.inFlight)
	threshold := int64(float64(b.config.MaxInFlight) * b.config.HighWaterMark)

	if inFlight >= threshold {
		atomic.StoreInt32(&b.blocked, 1)
		return true
	}

	// Check rate limit
	if b.config.MaxRatePerSecond > 0 {
		rate := b.GetCurrentRate()
		if rate >= float64(b.config.MaxRatePerSecond) {
			return true
		}
	}

	return false
}

// Wait blocks until backpressure is released or timeout.
func (b *BackpressureController) Wait() bool {
	select {
	case <-b.blockCh:
		return true
	case <-time.After(b.config.BlockTimeout):
		return false
	}
}

// GetCurrentRate returns the current processing rate per second.
func (b *BackpressureController) GetCurrentRate() float64 {
	b.rateMu.Lock()
	defer b.rateMu.Unlock()

	if len(b.rateWindow) == 0 {
		return 0
	}

	var total int64
	for _, point := range b.rateWindow {
		total += point.count
	}

	return float64(total)
}

// GetInFlight returns the current number of in-flight events.
func (b *BackpressureController) GetInFlight() int64 {
	return atomic.LoadInt64(&b.inFlight)
}

// GetStats returns backpressure statistics.
func (b *BackpressureController) GetStats() BackpressureStats {
	return BackpressureStats{
		InFlight:    atomic.LoadInt64(&b.inFlight),
		Submitted:   atomic.LoadInt64(&b.submitted),
		Completed:   atomic.LoadInt64(&b.completed),
		CurrentRate: b.GetCurrentRate(),
		IsBlocked:   atomic.LoadInt32(&b.blocked) == 1,
	}
}

// BackpressureStats contains backpressure statistics.
type BackpressureStats struct {
	InFlight    int64
	Submitted   int64
	Completed   int64
	CurrentRate float64
	IsBlocked   bool
}

func (b *BackpressureController) unblock() {
	if atomic.CompareAndSwapInt32(&b.blocked, 1, 0) {
		select {
		case b.blockCh <- struct{}{}:
		default:
		}
	}
}
