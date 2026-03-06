.PHONY: all build test clean run-webhook-server run-consumer-proxy docker-build

# Variables
BINARY_NAME=consumer-proxy
DOCKER_IMAGE=tributary-consumer-proxy
KAFKA_BROKERS?=localhost:9092
DISPATCHER_TYPE?=webhook
DISPATCHER_TARGET_URL?=http://localhost:8080/webhook

all: build

build:
	@echo "Building $(BINARY_NAME)..."
	go build -o $(BINARY_NAME) cmd/server/main.go

test:
	@echo "Running tests..."
	go test ./internal/dispatcher/... -v
	go test ./internal/consumer/... -v
	go test ./internal/subscription/... -v
	go test ./internal/offset/... -v

test-short:
	@echo "Running short tests..."
	go test ./... -short

run-webhook-server:
	@echo "Starting test webhook server on port 8080..."
	go run test/webhook_server.go

run-consumer-proxy: build
	@echo "Starting consumer proxy with $(DISPATCHER_TYPE) dispatcher..."
	KAFKA_BROKERS=$(KAFKA_BROKERS) \
	DISPATCHER_TYPE=$(DISPATCHER_TYPE) \
	DISPATCHER_TARGET_URL=$(DISPATCHER_TARGET_URL) \
	./$(BINARY_NAME)

dev-setup:
	@echo "Setting up development environment..."
	go mod download
	go mod tidy

clean:
	@echo "Cleaning..."
	rm -f $(BINARY_NAME)
	rm -rf dist/

docker-build:
	@echo "Building Docker image..."
	docker build -t $(DOCKER_IMAGE):latest .

docker-run:
	@echo "Running Docker container..."
	docker run -e KAFKA_BROKERS=$(KAFKA_BROKERS) \
	           -e DISPATCHER_TYPE=$(DISPATCHER_TYPE) \
	           -e DISPATCHER_TARGET_URL=$(DISPATCHER_TARGET_URL) \
	           $(DOCKER_IMAGE):latest

lint:
	@echo "Running linter..."
	gofmt -l .
	go vet ./...

fmt:
	@echo "Formatting code..."
	go fmt ./...

# Integration test with test webhook server
integration-test:
	@echo "Running integration tests..."
	./test/run_tests.sh

# Generate protobuf code (requires protoc)
generate-proto:
	@echo "Generating protobuf code..."
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	       proto/consumer.proto

.DEFAULT_GOAL := build
