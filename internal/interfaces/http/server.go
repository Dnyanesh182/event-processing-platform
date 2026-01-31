// Package http provides the HTTP API server and handlers.
package http

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/domain/event"
	"github.com/eventplatform/realtime-analytics/internal/infrastructure/queue"
	"github.com/eventplatform/realtime-analytics/internal/pkg/config"
	"github.com/eventplatform/realtime-analytics/internal/pkg/logging"
	"github.com/eventplatform/realtime-analytics/internal/pkg/metrics"
	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

// Server represents the HTTP API server.
type Server struct {
	httpServer *http.Server
	router     *mux.Router
	config     config.ServerConfig
	logger     *logging.Logger

	// Dependencies
	eventQueue  *queue.Queue
	authService AuthService
	eventRepo   event.Repository
}

// ServerDependencies holds dependencies for the server.
type ServerDependencies struct {
	EventQueue  *queue.Queue
	AuthService AuthService
	EventRepo   event.Repository
}

// NewServer creates a new HTTP server.
func NewServer(cfg config.ServerConfig, deps ServerDependencies) *Server {
	logger := logging.Default().WithComponent("http-server")

	s := &Server{
		router:      mux.NewRouter(),
		config:      cfg,
		logger:      logger,
		eventQueue:  deps.EventQueue,
		authService: deps.AuthService,
		eventRepo:   deps.EventRepo,
	}

	s.setupRoutes()

	s.httpServer = &http.Server{
		Addr:         fmt.Sprintf("%s:%s", cfg.Host, cfg.HTTPPort),
		Handler:      s.router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	return s
}

// setupRoutes configures all HTTP routes.
func (s *Server) setupRoutes() {
	// Middleware
	s.router.Use(s.loggingMiddleware)
	s.router.Use(s.metricsMiddleware)
	s.router.Use(s.recoveryMiddleware)

	// Health endpoints (no auth)
	s.router.HandleFunc("/health", s.handleHealth).Methods("GET")
	s.router.HandleFunc("/ready", s.handleReady).Methods("GET")

	// Metrics endpoint (no auth)
	s.router.Handle("/metrics", promhttp.Handler()).Methods("GET")

	// API v1 routes
	api := s.router.PathPrefix("/api/v1").Subrouter()
	api.Use(s.authMiddleware)

	// Events
	api.HandleFunc("/events", s.handleIngestEvent).Methods("POST")
	api.HandleFunc("/events/batch", s.handleIngestBatch).Methods("POST")
	api.HandleFunc("/events", s.handleQueryEvents).Methods("GET")
	api.HandleFunc("/events/{id}", s.handleGetEvent).Methods("GET")

	// Analytics
	api.HandleFunc("/analytics/throughput", s.handleGetThroughput).Methods("GET")
	api.HandleFunc("/analytics/metrics", s.handleGetMetrics).Methods("GET")
	api.HandleFunc("/analytics/timeseries", s.handleGetTimeSeries).Methods("GET")

	// System
	api.HandleFunc("/system/stats", s.handleGetSystemStats).Methods("GET")
}

// Start starts the HTTP server.
func (s *Server) Start() error {
	s.logger.Info("starting HTTP server",
		zap.String("addr", s.httpServer.Addr),
	)
	return s.httpServer.ListenAndServe()
}

// Shutdown gracefully shuts down the server.
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("shutting down HTTP server")
	return s.httpServer.Shutdown(ctx)
}

// Handler implementations

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	s.jsonResponse(w, http.StatusOK, map[string]string{"status": "healthy"})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	// Check dependencies
	// For now, just return OK
	s.jsonResponse(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) handleIngestEvent(w http.ResponseWriter, r *http.Request) {
	var req IngestEventRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.errorResponse(w, http.StatusBadRequest, "invalid request body")
		return
	}

	evt := event.NewEvent(req.Type, req.Source, req.Payload)
	if req.Timestamp != nil {
		evt.WithTimestamp(*req.Timestamp)
	}
	if req.Metadata != nil {
		evt.WithMetadata(*req.Metadata)
	}

	if err := evt.Validate(); err != nil {
		s.errorResponse(w, http.StatusBadRequest, err.Error())
		return
	}

	startTime := time.Now()

	if err := s.eventQueue.Publish(r.Context(), evt); err != nil {
		s.logger.Error("failed to publish event", zap.Error(err))
		s.errorResponse(w, http.StatusInternalServerError, "failed to ingest event")
		return
	}

	metrics.EventsIngestedTotal.WithLabelValues(evt.Type, evt.Source, "success").Inc()
	metrics.EventIngestionLatency.WithLabelValues(evt.Type).Observe(time.Since(startTime).Seconds())

	s.jsonResponse(w, http.StatusAccepted, IngestEventResponse{
		EventID:   evt.ID,
		Partition: evt.Partition,
		Offset:    evt.Offset,
	})
}

func (s *Server) handleIngestBatch(w http.ResponseWriter, r *http.Request) {
	var req IngestBatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.errorResponse(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if len(req.Events) == 0 {
		s.errorResponse(w, http.StatusBadRequest, "no events provided")
		return
	}

	if len(req.Events) > 1000 {
		s.errorResponse(w, http.StatusBadRequest, "batch size exceeds limit (1000)")
		return
	}

	events := make([]*event.Event, 0, len(req.Events))
	for _, reqEvt := range req.Events {
		evt := event.NewEvent(reqEvt.Type, reqEvt.Source, reqEvt.Payload)
		if reqEvt.Timestamp != nil {
			evt.WithTimestamp(*reqEvt.Timestamp)
		}
		if reqEvt.Metadata != nil {
			evt.WithMetadata(*reqEvt.Metadata)
		}

		if err := evt.Validate(); err != nil {
			s.errorResponse(w, http.StatusBadRequest, fmt.Sprintf("invalid event: %s", err.Error()))
			return
		}

		events = append(events, evt)
	}

	startTime := time.Now()

	if err := s.eventQueue.PublishBatch(r.Context(), events); err != nil {
		s.logger.Error("failed to publish batch", zap.Error(err))
		s.errorResponse(w, http.StatusInternalServerError, "failed to ingest batch")
		return
	}

	for _, evt := range events {
		metrics.EventsIngestedTotal.WithLabelValues(evt.Type, evt.Source, "success").Inc()
	}

	s.jsonResponse(w, http.StatusAccepted, IngestBatchResponse{
		Accepted: len(events),
		Latency:  time.Since(startTime).Milliseconds(),
	})
}

func (s *Server) handleQueryEvents(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()

	startTime, _ := strconv.ParseInt(query.Get("start_time"), 10, 64)
	endTime, _ := strconv.ParseInt(query.Get("end_time"), 10, 64)
	limit, _ := strconv.Atoi(query.Get("limit"))
	offset, _ := strconv.Atoi(query.Get("offset"))

	if limit == 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	if startTime == 0 {
		startTime = time.Now().Add(-1 * time.Hour).UnixMilli()
	}
	if endTime == 0 {
		endTime = time.Now().UnixMilli()
	}

	eventQuery := event.TimeRangeQuery{
		StartTime:   startTime,
		EndTime:     endTime,
		Source:      query.Get("source"),
		Limit:       limit,
		Offset:      offset,
		OrderByDesc: query.Get("order") == "desc",
	}

	events, err := s.eventRepo.FindByTimeRange(r.Context(), eventQuery)
	if err != nil {
		s.logger.Error("failed to query events", zap.Error(err))
		s.errorResponse(w, http.StatusInternalServerError, "failed to query events")
		return
	}

	s.jsonResponse(w, http.StatusOK, QueryEventsResponse{
		Events: events,
		Count:  len(events),
		Limit:  limit,
		Offset: offset,
	})
}

func (s *Server) handleGetEvent(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	eventID := vars["id"]

	evt, err := s.eventRepo.FindByID(r.Context(), eventID)
	if err == event.ErrEventNotFound {
		s.errorResponse(w, http.StatusNotFound, "event not found")
		return
	}
	if err != nil {
		s.logger.Error("failed to get event", zap.Error(err))
		s.errorResponse(w, http.StatusInternalServerError, "failed to get event")
		return
	}

	s.jsonResponse(w, http.StatusOK, evt)
}

func (s *Server) handleGetThroughput(w http.ResponseWriter, r *http.Request) {
	// Return current throughput metrics
	s.jsonResponse(w, http.StatusOK, map[string]interface{}{
		"timestamp":      time.Now().UTC(),
		"events_per_sec": 0, // Would be populated from real-time metrics store
		"bytes_per_sec":  0,
	})
}

func (s *Server) handleGetMetrics(w http.ResponseWriter, r *http.Request) {
	// Return aggregated metrics
	s.jsonResponse(w, http.StatusOK, map[string]interface{}{
		"total_events":   0,
		"avg_latency_ms": 0,
		"error_rate":     0,
	})
}

func (s *Server) handleGetTimeSeries(w http.ResponseWriter, r *http.Request) {
	// Return time series data
	s.jsonResponse(w, http.StatusOK, map[string]interface{}{
		"metric": "count",
		"points": []interface{}{},
	})
}

func (s *Server) handleGetSystemStats(w http.ResponseWriter, r *http.Request) {
	stats := map[string]interface{}{
		"timestamp":      time.Now().UTC(),
		"queue_depth":    0,
		"partitions":     s.eventQueue.NumPartitions(),
		"active_workers": 0,
	}

	s.jsonResponse(w, http.StatusOK, stats)
}

// Response helpers

func (s *Server) jsonResponse(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func (s *Server) errorResponse(w http.ResponseWriter, status int, message string) {
	s.jsonResponse(w, status, ErrorResponse{
		Error:   http.StatusText(status),
		Message: message,
	})
}
