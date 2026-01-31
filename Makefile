.PHONY: all build run test clean deps lint fmt proto docker

# Variables
BINARY_NAME=eventplatform
GO=go
GOFLAGS=-ldflags="-s -w"

# Directories
CMD_DIR=cmd/server
BUILD_DIR=bin
DATA_DIR=data

# Default target
all: deps build

# Install dependencies
deps:
	@echo "Installing dependencies..."
	$(GO) mod download
	$(GO) mod tidy

# Build the application
build:
	@echo "Building $(BINARY_NAME)..."
	@mkdir -p $(BUILD_DIR)
	$(GO) build $(GOFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME).exe ./$(CMD_DIR)
	@echo "Build complete: $(BUILD_DIR)/$(BINARY_NAME).exe"

# Build for development (with debug info)
build-dev:
	@echo "Building $(BINARY_NAME) for development..."
	@mkdir -p $(BUILD_DIR)
	$(GO) build -o $(BUILD_DIR)/$(BINARY_NAME).exe ./$(CMD_DIR)

# Run the application
run: build
	@echo "Starting $(BINARY_NAME)..."
	./$(BUILD_DIR)/$(BINARY_NAME).exe

# Run in development mode (with hot reload using air if available)
dev:
	@if command -v air > /dev/null; then \
		air; \
	else \
		echo "Air not found, running directly..."; \
		$(GO) run ./$(CMD_DIR); \
	fi

# Run tests
test:
	@echo "Running tests..."
	$(GO) test -v -race -cover ./...

# Run tests with coverage report
test-coverage:
	@echo "Running tests with coverage..."
	$(GO) test -v -race -coverprofile=coverage.out ./...
	$(GO) tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"

# Run integration tests
test-integration:
	@echo "Running integration tests..."
	$(GO) test -v -tags=integration ./...

# Run linting
lint:
	@echo "Running linter..."
	@if command -v golangci-lint > /dev/null; then \
		golangci-lint run ./...; \
	else \
		echo "golangci-lint not installed. Install with: go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest"; \
	fi

# Format code
fmt:
	@echo "Formatting code..."
	$(GO) fmt ./...
	@if command -v goimports > /dev/null; then \
		goimports -w .; \
	fi

# Generate protobuf files
proto:
	@echo "Generating protobuf files..."
	@if command -v protoc > /dev/null; then \
		protoc --go_out=. --go-grpc_out=. api/proto/*.proto; \
	else \
		echo "protoc not installed"; \
	fi

# Clean build artifacts
clean:
	@echo "Cleaning..."
	@rm -rf $(BUILD_DIR)
	@rm -f coverage.out coverage.html
	@echo "Clean complete"

# Clean data directories (use with caution!)
clean-data:
	@echo "Cleaning data directories..."
	@rm -rf $(DATA_DIR)/wal $(DATA_DIR)/segments
	@echo "Data directories cleaned"

# Initialize data directories
init-data:
	@echo "Initializing data directories..."
	@mkdir -p $(DATA_DIR)/wal $(DATA_DIR)/segments
	@echo "Data directories created"

# Run load test
loadtest:
	@echo "Running load test..."
	$(GO) run cmd/tools/loadtest/main.go

# Generate API documentation
docs:
	@echo "Generating API documentation..."
	@if command -v swag > /dev/null; then \
		swag init -g cmd/server/main.go -o api/openapi; \
	else \
		echo "swag not installed. Install with: go install github.com/swaggo/swag/cmd/swag@latest"; \
	fi

# Check if MongoDB is running
check-mongo:
	@echo "Checking MongoDB connection..."
	@mongosh --eval "db.adminCommand('ping')" --quiet || echo "MongoDB is not running!"

# Help
help:
	@echo "Available targets:"
	@echo "  all            - Install deps and build"
	@echo "  deps           - Install Go dependencies"
	@echo "  build          - Build the application"
	@echo "  build-dev      - Build with debug info"
	@echo "  run            - Build and run"
	@echo "  dev            - Run in development mode"
	@echo "  test           - Run unit tests"
	@echo "  test-coverage  - Run tests with coverage"
	@echo "  test-integration - Run integration tests"
	@echo "  lint           - Run linter"
	@echo "  fmt            - Format code"
	@echo "  proto          - Generate protobuf files"
	@echo "  clean          - Clean build artifacts"
	@echo "  clean-data     - Clean data directories"
	@echo "  init-data      - Initialize data directories"
	@echo "  loadtest       - Run load test"
	@echo "  docs           - Generate API docs"
	@echo "  check-mongo    - Check MongoDB connection"
	@echo "  help           - Show this help"
