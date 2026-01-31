// Package cache provides an in-memory cache for hot path data.
package cache

import (
	"sync"
	"time"
)

// Cache is a thread-safe in-memory cache with TTL support.
type Cache[V any] struct {
	mu    sync.RWMutex
	items map[string]*cacheItem[V]
	ttl   time.Duration
}

type cacheItem[V any] struct {
	value     V
	expiresAt time.Time
}

// New creates a new cache with the specified TTL.
func New[V any](ttl time.Duration) *Cache[V] {
	c := &Cache[V]{
		items: make(map[string]*cacheItem[V]),
		ttl:   ttl,
	}

	// Start cleanup goroutine
	go c.cleanupLoop()

	return c
}

// Get retrieves a value from the cache.
func (c *Cache[V]) Get(key string) (V, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	item, exists := c.items[key]
	if !exists {
		var zero V
		return zero, false
	}

	if time.Now().After(item.expiresAt) {
		var zero V
		return zero, false
	}

	return item.value, true
}

// Set stores a value in the cache.
func (c *Cache[V]) Set(key string, value V) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.items[key] = &cacheItem[V]{
		value:     value,
		expiresAt: time.Now().Add(c.ttl),
	}
}

// SetWithTTL stores a value with a custom TTL.
func (c *Cache[V]) SetWithTTL(key string, value V, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.items[key] = &cacheItem[V]{
		value:     value,
		expiresAt: time.Now().Add(ttl),
	}
}

// Delete removes a value from the cache.
func (c *Cache[V]) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.items, key)
}

// Clear removes all values from the cache.
func (c *Cache[V]) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items = make(map[string]*cacheItem[V])
}

// Size returns the number of items in the cache.
func (c *Cache[V]) Size() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.items)
}

// Keys returns all keys in the cache.
func (c *Cache[V]) Keys() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	keys := make([]string, 0, len(c.items))
	for key := range c.items {
		keys = append(keys, key)
	}
	return keys
}

func (c *Cache[V]) cleanupLoop() {
	ticker := time.NewTicker(c.ttl)
	defer ticker.Stop()

	for range ticker.C {
		c.cleanup()
	}
}

func (c *Cache[V]) cleanup() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	for key, item := range c.items {
		if now.After(item.expiresAt) {
			delete(c.items, key)
		}
	}
}

// RealTimeMetricsCache provides a cache specifically for real-time metrics.
type RealTimeMetricsCache struct {
	throughput *RingBuffer[float64]
	latency    *RingBuffer[float64]
	errorRate  *RingBuffer[float64]

	mu          sync.RWMutex
	eventCounts map[string]int64
	lastReset   time.Time
}

// NewRealTimeMetricsCache creates a new real-time metrics cache.
func NewRealTimeMetricsCache(windowSize int) *RealTimeMetricsCache {
	return &RealTimeMetricsCache{
		throughput:  NewRingBuffer[float64](windowSize),
		latency:     NewRingBuffer[float64](windowSize),
		errorRate:   NewRingBuffer[float64](windowSize),
		eventCounts: make(map[string]int64),
		lastReset:   time.Now(),
	}
}

// RecordThroughput records a throughput data point.
func (c *RealTimeMetricsCache) RecordThroughput(value float64) {
	c.throughput.Add(value)
}

// RecordLatency records a latency data point.
func (c *RealTimeMetricsCache) RecordLatency(value float64) {
	c.latency.Add(value)
}

// RecordError records an error rate data point.
func (c *RealTimeMetricsCache) RecordError(value float64) {
	c.errorRate.Add(value)
}

// IncrementEventCount increments the count for an event type.
func (c *RealTimeMetricsCache) IncrementEventCount(eventType string) {
	c.mu.Lock()
	c.eventCounts[eventType]++
	c.mu.Unlock()
}

// GetThroughputHistory returns the throughput history.
func (c *RealTimeMetricsCache) GetThroughputHistory() []float64 {
	return c.throughput.GetAll()
}

// GetLatencyHistory returns the latency history.
func (c *RealTimeMetricsCache) GetLatencyHistory() []float64 {
	return c.latency.GetAll()
}

// GetEventCounts returns the event counts by type.
func (c *RealTimeMetricsCache) GetEventCounts() map[string]int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	counts := make(map[string]int64)
	for k, v := range c.eventCounts {
		counts[k] = v
	}
	return counts
}

// RingBuffer is a fixed-size circular buffer.
type RingBuffer[T any] struct {
	mu    sync.RWMutex
	data  []T
	size  int
	head  int
	count int
}

// NewRingBuffer creates a new ring buffer.
func NewRingBuffer[T any](size int) *RingBuffer[T] {
	return &RingBuffer[T]{
		data: make([]T, size),
		size: size,
	}
}

// Add adds a value to the ring buffer.
func (r *RingBuffer[T]) Add(value T) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.data[r.head] = value
	r.head = (r.head + 1) % r.size
	if r.count < r.size {
		r.count++
	}
}

// GetAll returns all values in the ring buffer in order.
func (r *RingBuffer[T]) GetAll() []T {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if r.count == 0 {
		return nil
	}

	result := make([]T, r.count)
	start := 0
	if r.count == r.size {
		start = r.head
	}

	for i := 0; i < r.count; i++ {
		result[i] = r.data[(start+i)%r.size]
	}

	return result
}

// GetLast returns the last n values.
func (r *RingBuffer[T]) GetLast(n int) []T {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if n > r.count {
		n = r.count
	}

	result := make([]T, n)
	for i := 0; i < n; i++ {
		idx := (r.head - n + i + r.size) % r.size
		result[i] = r.data[idx]
	}

	return result
}

// Size returns the current number of items.
func (r *RingBuffer[T]) Size() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.count
}
