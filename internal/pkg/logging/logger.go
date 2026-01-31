// Package logging provides structured JSON logging for the event processing platform.
// It uses uber-go/zap for high-performance, production-ready logging.
package logging

import (
	"os"
	"strings"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Logger wraps zap.Logger with additional context methods.
type Logger struct {
	*zap.Logger
}

var defaultLogger *Logger

// Init initializes the global logger with the specified level and format.
func Init(level, format string) (*Logger, error) {
	var zapLevel zapcore.Level
	switch strings.ToLower(level) {
	case "debug":
		zapLevel = zapcore.DebugLevel
	case "info":
		zapLevel = zapcore.InfoLevel
	case "warn":
		zapLevel = zapcore.WarnLevel
	case "error":
		zapLevel = zapcore.ErrorLevel
	default:
		zapLevel = zapcore.InfoLevel
	}

	encoderConfig := zapcore.EncoderConfig{
		TimeKey:        "timestamp",
		LevelKey:       "level",
		NameKey:        "logger",
		CallerKey:      "caller",
		FunctionKey:    zapcore.OmitKey,
		MessageKey:     "message",
		StacktraceKey:  "stacktrace",
		LineEnding:     zapcore.DefaultLineEnding,
		EncodeLevel:    zapcore.LowercaseLevelEncoder,
		EncodeTime:     zapcore.ISO8601TimeEncoder,
		EncodeDuration: zapcore.MillisDurationEncoder,
		EncodeCaller:   zapcore.ShortCallerEncoder,
	}

	var encoder zapcore.Encoder
	if strings.ToLower(format) == "console" {
		encoder = zapcore.NewConsoleEncoder(encoderConfig)
	} else {
		encoder = zapcore.NewJSONEncoder(encoderConfig)
	}

	core := zapcore.NewCore(
		encoder,
		zapcore.AddSync(os.Stdout),
		zapLevel,
	)

	zapLogger := zap.New(core, zap.AddCaller(), zap.AddStacktrace(zapcore.ErrorLevel))
	defaultLogger = &Logger{Logger: zapLogger}
	return defaultLogger, nil
}

// Default returns the default logger instance.
func Default() *Logger {
	if defaultLogger == nil {
		// Create a basic logger if Init wasn't called
		zapLogger, _ := zap.NewProduction()
		defaultLogger = &Logger{Logger: zapLogger}
	}
	return defaultLogger
}

// WithComponent creates a child logger with a component field.
func (l *Logger) WithComponent(component string) *Logger {
	return &Logger{Logger: l.With(zap.String("component", component))}
}

// WithRequestID creates a child logger with a request ID field.
func (l *Logger) WithRequestID(requestID string) *Logger {
	return &Logger{Logger: l.With(zap.String("request_id", requestID))}
}

// WithEventID creates a child logger with an event ID field.
func (l *Logger) WithEventID(eventID string) *Logger {
	return &Logger{Logger: l.With(zap.String("event_id", eventID))}
}

// WithPartition creates a child logger with a partition field.
func (l *Logger) WithPartition(partition int) *Logger {
	return &Logger{Logger: l.With(zap.Int("partition", partition))}
}

// WithConsumerGroup creates a child logger with a consumer group field.
func (l *Logger) WithConsumerGroup(group string) *Logger {
	return &Logger{Logger: l.With(zap.String("consumer_group", group))}
}

// Sync flushes any buffered log entries.
func (l *Logger) Sync() error {
	return l.Logger.Sync()
}

// Convenience package-level functions that use the default logger

// Info logs a message at info level.
func Info(msg string, fields ...zap.Field) {
	Default().Info(msg, fields...)
}

// Debug logs a message at debug level.
func Debug(msg string, fields ...zap.Field) {
	Default().Debug(msg, fields...)
}

// Warn logs a message at warn level.
func Warn(msg string, fields ...zap.Field) {
	Default().Warn(msg, fields...)
}

// Error logs a message at error level.
func Error(msg string, fields ...zap.Field) {
	Default().Error(msg, fields...)
}

// Fatal logs a message at fatal level and exits.
func Fatal(msg string, fields ...zap.Field) {
	Default().Fatal(msg, fields...)
}
