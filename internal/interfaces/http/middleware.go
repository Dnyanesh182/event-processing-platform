// Package http provides middleware for the HTTP server.
package http

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/eventplatform/realtime-analytics/internal/domain/auth"
	"github.com/eventplatform/realtime-analytics/internal/pkg/metrics"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

// contextKey is a custom type for context keys.
type contextKey string

const (
	contextKeyRequestID = contextKey("request_id")
	contextKeyAuthCtx   = contextKey("auth_context")
)

// loggingMiddleware logs incoming requests.
func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		startTime := time.Now()

		// Generate request ID
		requestID := r.Header.Get("X-Request-ID")
		if requestID == "" {
			requestID = uuid.New().String()
		}

		// Add to context
		ctx := context.WithValue(r.Context(), contextKeyRequestID, requestID)
		r = r.WithContext(ctx)

		// Add to response headers
		w.Header().Set("X-Request-ID", requestID)

		// Wrap response writer to capture status
		wrapped := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		next.ServeHTTP(wrapped, r)

		// Log the request
		s.logger.Info("request completed",
			zap.String("request_id", requestID),
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.Int("status", wrapped.statusCode),
			zap.Duration("latency", time.Since(startTime)),
			zap.String("remote_addr", r.RemoteAddr),
		)
	})
}

// metricsMiddleware collects HTTP metrics.
func (s *Server) metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		startTime := time.Now()

		wrapped := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		next.ServeHTTP(wrapped, r)

		// Record metrics
		latency := time.Since(startTime)
		path := r.URL.Path

		metrics.HTTPRequestsTotal.WithLabelValues(r.Method, path, http.StatusText(wrapped.statusCode)).Inc()
		metrics.HTTPRequestLatency.WithLabelValues(r.Method, path).Observe(latency.Seconds())
	})
}

// recoveryMiddleware recovers from panics.
func (s *Server) recoveryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := recover(); err != nil {
				s.logger.Error("panic recovered",
					zap.Any("error", err),
					zap.String("path", r.URL.Path),
				)
				s.errorResponse(w, http.StatusInternalServerError, "internal server error")
			}
		}()

		next.ServeHTTP(w, r)
	})
}

// authMiddleware handles authentication.
func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var authCtx *auth.AuthContext

		// Check for JWT token
		authHeader := r.Header.Get("Authorization")
		if strings.HasPrefix(authHeader, "Bearer ") {
			token := strings.TrimPrefix(authHeader, "Bearer ")
			ctx, err := s.authService.ValidateJWT(token)
			if err == nil {
				authCtx = ctx
			}
		}

		// Check for API key
		if authCtx == nil {
			apiKey := r.Header.Get("X-API-Key")
			if apiKey != "" {
				ctx, err := s.authService.ValidateAPIKey(apiKey)
				if err == nil {
					authCtx = ctx
				}
			}
		}

		// If no valid auth, return 401
		if authCtx == nil {
			s.errorResponse(w, http.StatusUnauthorized, "authentication required")
			return
		}

		// Add request ID to auth context
		if reqID, ok := r.Context().Value(contextKeyRequestID).(string); ok {
			authCtx.RequestID = reqID
		}

		// Add auth context to request context
		ctx := context.WithValue(r.Context(), contextKeyAuthCtx, authCtx)
		r = r.WithContext(ctx)

		// Record auth metric
		metrics.AuthRequestsTotal.WithLabelValues(authCtx.AuthMethod, "success").Inc()

		next.ServeHTTP(w, r)
	})
}

// GetAuthContext retrieves the auth context from the request.
func GetAuthContext(r *http.Request) *auth.AuthContext {
	if ctx, ok := r.Context().Value(contextKeyAuthCtx).(*auth.AuthContext); ok {
		return ctx
	}
	return nil
}

// GetRequestID retrieves the request ID from the request.
func GetRequestID(r *http.Request) string {
	if id, ok := r.Context().Value(contextKeyRequestID).(string); ok {
		return id
	}
	return ""
}

// responseWriter wraps http.ResponseWriter to capture the status code.
type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}
