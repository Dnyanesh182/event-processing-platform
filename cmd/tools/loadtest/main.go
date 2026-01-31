// Package main provides a load testing tool for the event platform.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type Config struct {
	URL      string
	RPS      int
	Duration time.Duration
	Workers  int
	APIKey   string
}

type Stats struct {
	Requests   int64
	Errors     int64
	TotalTime  int64 // nanoseconds
	MinLatency int64
	MaxLatency int64
}

func main() {
	cfg := Config{}
	flag.StringVar(&cfg.URL, "url", "http://localhost:8080/api/v1/events", "Target URL")
	flag.IntVar(&cfg.RPS, "rps", 1000, "Requests per second")
	flag.DurationVar(&cfg.Duration, "duration", 60*time.Second, "Test duration")
	flag.IntVar(&cfg.Workers, "workers", 50, "Number of concurrent workers")
	flag.StringVar(&cfg.APIKey, "api-key", "dev-test-key", "API key for authentication")
	flag.Parse()

	fmt.Printf("Starting load test:\n")
	fmt.Printf("  URL:      %s\n", cfg.URL)
	fmt.Printf("  RPS:      %d\n", cfg.RPS)
	fmt.Printf("  Duration: %s\n", cfg.Duration)
	fmt.Printf("  Workers:  %d\n", cfg.Workers)
	fmt.Println()

	stats := runLoadTest(cfg)
	printStats(stats, cfg.Duration)
}

func runLoadTest(cfg Config) Stats {
	var stats Stats
	stats.MinLatency = int64(^uint64(0) >> 1) // Max int64

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        cfg.Workers * 2,
			MaxIdleConnsPerHost: cfg.Workers * 2,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	// Event types for variety
	eventTypes := []string{
		"user.clicked",
		"user.viewed",
		"order.created",
		"order.completed",
		"payment.processed",
		"session.started",
		"session.ended",
	}

	sources := []string{
		"web-app",
		"mobile-ios",
		"mobile-android",
		"api-service",
	}

	// Create work channel
	workCh := make(chan struct{}, cfg.Workers*10)
	var wg sync.WaitGroup

	// Start workers
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for range workCh {
				// Generate random event
				event := map[string]interface{}{
					"type":   eventTypes[rand.Intn(len(eventTypes))],
					"source": sources[rand.Intn(len(sources))],
					"payload": map[string]interface{}{
						"user_id":    fmt.Sprintf("user-%d", rand.Intn(10000)),
						"session_id": fmt.Sprintf("session-%d", rand.Intn(1000)),
						"latency_ms": rand.Float64() * 100,
						"page":       fmt.Sprintf("/page/%d", rand.Intn(100)),
					},
				}

				body, _ := json.Marshal(event)

				start := time.Now()
				req, _ := http.NewRequest("POST", cfg.URL, bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-API-Key", cfg.APIKey)

				resp, err := client.Do(req)
				latency := time.Since(start).Nanoseconds()

				atomic.AddInt64(&stats.Requests, 1)
				atomic.AddInt64(&stats.TotalTime, latency)

				if err != nil || resp.StatusCode >= 400 {
					atomic.AddInt64(&stats.Errors, 1)
				}

				if resp != nil {
					resp.Body.Close()
				}

				// Update min/max latency
				for {
					min := atomic.LoadInt64(&stats.MinLatency)
					if latency >= min || atomic.CompareAndSwapInt64(&stats.MinLatency, min, latency) {
						break
					}
				}
				for {
					max := atomic.LoadInt64(&stats.MaxLatency)
					if latency <= max || atomic.CompareAndSwapInt64(&stats.MaxLatency, max, latency) {
						break
					}
				}
			}
		}()
	}

	// Rate limiter
	interval := time.Second / time.Duration(cfg.RPS)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	deadline := time.Now().Add(cfg.Duration)
	for time.Now().Before(deadline) {
		select {
		case <-ticker.C:
			select {
			case workCh <- struct{}{}:
			default:
				// Channel full, skip
			}
		}
	}

	close(workCh)
	wg.Wait()

	return stats
}

func printStats(stats Stats, duration time.Duration) {
	fmt.Println("\n=== Load Test Results ===")
	fmt.Printf("Total Requests:  %d\n", stats.Requests)
	fmt.Printf("Errors:          %d (%.2f%%)\n", stats.Errors, float64(stats.Errors)/float64(stats.Requests)*100)
	fmt.Printf("Actual RPS:      %.2f\n", float64(stats.Requests)/duration.Seconds())

	if stats.Requests > 0 {
		avgLatency := time.Duration(stats.TotalTime / stats.Requests)
		fmt.Printf("Avg Latency:     %s\n", avgLatency)
		fmt.Printf("Min Latency:     %s\n", time.Duration(stats.MinLatency))
		fmt.Printf("Max Latency:     %s\n", time.Duration(stats.MaxLatency))
	}

	fmt.Println("=========================")
}
