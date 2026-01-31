// Package main is the entry point for the event processing platform.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	authsvc "github.com/eventplatform/realtime-analytics/internal/application/auth"
	"github.com/eventplatform/realtime-analytics/internal/application/processing"
	"github.com/eventplatform/realtime-analytics/internal/domain/event"
	"github.com/eventplatform/realtime-analytics/internal/infrastructure/mongodb"
	"github.com/eventplatform/realtime-analytics/internal/infrastructure/queue"
	"github.com/eventplatform/realtime-analytics/internal/infrastructure/wal"
	httpapi "github.com/eventplatform/realtime-analytics/internal/interfaces/http"
	"github.com/eventplatform/realtime-analytics/internal/interfaces/websocket"
	"github.com/eventplatform/realtime-analytics/internal/pkg/config"
	"github.com/eventplatform/realtime-analytics/internal/pkg/logging"
	"go.uber.org/zap"
)

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load config: %v\n", err)
		os.Exit(1)
	}

	// Initialize logging
	logger, err := logging.Init(cfg.Logging.Level, cfg.Logging.Format)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize logging: %v\n", err)
		os.Exit(1)
	}
	defer logger.Sync()

	logger.Info("starting event processing platform",
		zap.String("http_port", cfg.Server.HTTPPort),
		zap.String("grpc_port", cfg.Server.GRPCPort),
	)

	// Create context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize MongoDB
	mongoClient, err := mongodb.NewClient(ctx, cfg.MongoDB)
	if err != nil {
		logger.Fatal("failed to connect to MongoDB", zap.Error(err))
	}
	defer mongoClient.Close(ctx)

	// Create indexes
	if err := mongoClient.CreateIndexes(ctx); err != nil {
		logger.Fatal("failed to create indexes", zap.Error(err))
	}

	// Initialize repositories
	eventRepo := mongodb.NewEventRepository(mongoClient)
	offsetRepo := mongodb.NewOffsetRepository(mongoClient)
	metricsRepo := mongodb.NewMetricsRepository(mongoClient)

	// Initialize event queue
	queueOpts := queue.QueueOptions{
		DataDir:       cfg.Queue.DataDir,
		NumPartitions: cfg.Queue.Partitions,
		SegmentSizeMB: cfg.Queue.SegmentSizeMB,
		BufferSize:    10000,
		SyncMode:      wal.SyncBatch,
	}

	eventQueue, err := queue.NewQueue(queueOpts)
	if err != nil {
		logger.Fatal("failed to create event queue", zap.Error(err))
	}
	defer eventQueue.Close()

	// Initialize processing engine
	processorFunc := func(ctx context.Context, evt *event.Event) error {
		// Save to MongoDB
		return eventRepo.Save(ctx, evt)
	}

	engineOpts := processing.EngineOptions{
		Workers:             cfg.Processing.Workers,
		InputBufferSize:     cfg.Processing.BatchSize * 10,
		EnableDeduplication: true,
		DeduplicationTTL:    5 * time.Minute,
		BackpressureConfig:  processing.DefaultBackpressureConfig(),
	}

	processingEngine := processing.NewEngine(engineOpts, processorFunc)

	// Register window aggregations
	processingEngine.RegisterTumblingWindow(
		"1m_aggregation",
		time.Minute,
		processing.NewDefaultAggregator(),
	)

	processingEngine.RegisterSlidingWindow(
		"5m_sliding",
		5*time.Minute,
		time.Minute,
		processing.NewDefaultAggregator(),
	)

	if err := processingEngine.Start(); err != nil {
		logger.Fatal("failed to start processing engine", zap.Error(err))
	}
	defer processingEngine.Stop()

	// Initialize auth service
	authService := authsvc.NewService(cfg.Auth, nil)

	// Initialize WebSocket hub
	wsHub := websocket.NewHub()
	go wsHub.Run()

	// Create consumer to feed processing engine
	consumerOpts := queue.DefaultConsumerOptions()
	consumer, err := eventQueue.Subscribe("processor", consumerOpts)
	if err != nil {
		logger.Fatal("failed to create consumer", zap.Error(err))
	}

	go func() {
		if err := consumer.Start(); err != nil {
			logger.Error("consumer start failed", zap.Error(err))
			return
		}

		for evt := range consumer.Events() {
			if err := processingEngine.Submit(evt); err != nil {
				logger.Error("failed to submit event to engine",
					zap.String("event_id", evt.ID),
					zap.Error(err),
				)
			}

			// Broadcast to WebSocket clients
			wsHub.BroadcastToTopic("events", websocket.NewServerMessage("event", evt))
		}
	}()

	// Start real-time metrics broadcaster
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				stats := processingEngine.GetStats()
				wsHub.BroadcastToTopic("metrics", websocket.NewServerMessage("stats", map[string]interface{}{
					"queue_depth":    stats.QueueDepth,
					"active_workers": stats.ActiveWorkers,
					"consumer_lag":   consumer.Lag(),
				}))
			}
		}
	}()

	// Initialize HTTP server
	httpServer := httpapi.NewServer(cfg.Server, httpapi.ServerDependencies{
		EventQueue:  eventQueue,
		AuthService: authService,
		EventRepo:   eventRepo,
	})

	// Start HTTP server
	go func() {
		if err := httpServer.Start(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("HTTP server failed", zap.Error(err))
		}
	}()

	// Log startup info
	logger.Info("event processing platform started",
		zap.String("http_addr", fmt.Sprintf("http://%s:%s", cfg.Server.Host, cfg.Server.HTTPPort)),
		zap.Int("partitions", cfg.Queue.Partitions),
		zap.Int("workers", cfg.Processing.Workers),
	)

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	logger.Info("shutdown signal received, starting graceful shutdown")

	// Create shutdown context with timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	// Stop accepting new requests
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("HTTP server shutdown error", zap.Error(err))
	}

	// Stop consumer
	if err := consumer.Stop(); err != nil {
		logger.Error("consumer stop error", zap.Error(err))
	}

	// Cancel context to stop background goroutines
	cancel()

	logger.Info("shutdown complete")

	// Use repositories to avoid unused variable warnings
	_ = offsetRepo
	_ = metricsRepo
}
