// Package config provides configuration management for the event processing platform.
// It supports environment variables, .env files, and sensible defaults.
package config

import (
	"os"
	"runtime"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

// Config holds all configuration for the application.
type Config struct {
	Server     ServerConfig
	MongoDB    MongoDBConfig
	Queue      QueueConfig
	Processing ProcessingConfig
	Auth       AuthConfig
	Logging    LoggingConfig
	Metrics    MetricsConfig
}

// ServerConfig holds HTTP and gRPC server settings.
type ServerConfig struct {
	HTTPPort string
	GRPCPort string
	Host     string
}

// MongoDBConfig holds MongoDB connection settings.
type MongoDBConfig struct {
	URI         string
	Database    string
	MaxPoolSize uint64
	MinPoolSize uint64
}

// QueueConfig holds event queue settings.
type QueueConfig struct {
	DataDir        string
	SegmentSizeMB  int
	Partitions     int
	RetentionHours int
}

// ProcessingConfig holds stream processing settings.
type ProcessingConfig struct {
	Workers                   int
	BatchSize                 int
	WindowSizeSeconds         int
	CheckpointIntervalSeconds int
}

// AuthConfig holds authentication settings.
type AuthConfig struct {
	JWTSecret    string
	JWTExpiry    time.Duration
	APIKeyHeader string
}

// LoggingConfig holds logging settings.
type LoggingConfig struct {
	Level  string
	Format string
}

// MetricsConfig holds metrics settings.
type MetricsConfig struct {
	Enabled bool
	Path    string
}

// Load reads configuration from environment variables and .env file.
func Load() (*Config, error) {
	// Load .env file if it exists (ignore error if not found)
	_ = godotenv.Load()

	cfg := &Config{
		Server: ServerConfig{
			HTTPPort: getEnv("SERVER_HTTP_PORT", "8080"),
			GRPCPort: getEnv("SERVER_GRPC_PORT", "9090"),
			Host:     getEnv("SERVER_HOST", "0.0.0.0"),
		},
		MongoDB: MongoDBConfig{
			URI:         getEnv("MONGODB_URI", "mongodb://localhost:27017"),
			Database:    getEnv("MONGODB_DATABASE", "eventplatform"),
			MaxPoolSize: getEnvUint64("MONGODB_MAX_POOL_SIZE", 100),
			MinPoolSize: getEnvUint64("MONGODB_MIN_POOL_SIZE", 10),
		},
		Queue: QueueConfig{
			DataDir:        getEnv("QUEUE_DATA_DIR", "./data"),
			SegmentSizeMB:  getEnvInt("QUEUE_SEGMENT_SIZE_MB", 128),
			Partitions:     getEnvInt("QUEUE_PARTITIONS", 8),
			RetentionHours: getEnvInt("QUEUE_RETENTION_HOURS", 168), // 7 days
		},
		Processing: ProcessingConfig{
			Workers:                   getEnvInt("PROCESSING_WORKERS", 0), // 0 = auto (2x CPU)
			BatchSize:                 getEnvInt("PROCESSING_BATCH_SIZE", 1000),
			WindowSizeSeconds:         getEnvInt("PROCESSING_WINDOW_SIZE_SECONDS", 60),
			CheckpointIntervalSeconds: getEnvInt("PROCESSING_CHECKPOINT_INTERVAL_SECONDS", 30),
		},
		Auth: AuthConfig{
			JWTSecret:    getEnv("JWT_SECRET", ""),
			JWTExpiry:    time.Duration(getEnvInt("JWT_EXPIRY_HOURS", 24)) * time.Hour,
			APIKeyHeader: getEnv("API_KEY_HEADER", "X-API-Key"),
		},
		Logging: LoggingConfig{
			Level:  getEnv("LOG_LEVEL", "info"),
			Format: getEnv("LOG_FORMAT", "json"),
		},
		Metrics: MetricsConfig{
			Enabled: getEnvBool("METRICS_ENABLED", true),
			Path:    getEnv("METRICS_PATH", "/metrics"),
		},
	}

	// Auto-configure workers if set to 0
	if cfg.Processing.Workers == 0 {
		cfg.Processing.Workers = runtime.NumCPU() * 2
	}

	return cfg, nil
}

// Helper functions for environment variable parsing

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getEnvUint64(key string, defaultValue uint64) uint64 {
	if value := os.Getenv(key); value != "" {
		if uintValue, err := strconv.ParseUint(value, 10, 64); err == nil {
			return uintValue
		}
	}
	return defaultValue
}

func getEnvBool(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		if boolValue, err := strconv.ParseBool(value); err == nil {
			return boolValue
		}
	}
	return defaultValue
}
