#!/bin/bash

# Tributary Consumer Proxy Test Script
# This script tests the webhook dispatcher functionality

set -e

echo "=========================================="
echo "Tributary Consumer Proxy - Test Script"
echo "=========================================="
echo ""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
WEBHOOK_PORT=${WEBHOOK_PORT:-8080}
CONSUMER_PROXY_PORT=${CONSUMER_PROXY_PORT:-8081}
KAFKA_BROKERS=${KAFKA_BROKERS:-localhost:9092}

# Function to print colored output
print_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if required tools are available
check_dependencies() {
    print_info "Checking dependencies..."
    
    if ! command -v curl &> /dev/null; then
        print_error "curl is required but not installed"
        exit 1
    fi
    
    # Check for kcat or kafka-console-producer
    if command -v kcat &> /dev/null; then
        KAFKA_PRODUCER="kcat"
    elif command -v kafka-console-producer &> /dev/null; then
        KAFKA_PRODUCER="kafka-console-producer"
    else
        print_warn "No Kafka producer found (kcat or kafka-console-producer)"
        print_warn "Will use curl to produce messages via HTTP if available"
    fi
    
    print_info "Dependencies OK"
}

# Start test webhook server
start_webhook_server() {
    print_info "Starting test webhook server on port $WEBHOOK_PORT..."
    
    # Check if port is already in use
    if lsof -Pi :$WEBHOOK_PORT -sTCP:LISTEN -t >/dev/null 2>&1; then
        print_warn "Port $WEBHOOK_PORT is already in use, assuming webhook server is running"
        return
    fi
    
    # Start webhook server in background
    go run test/webhook_server.go &
    WEBHOOK_PID=$!
    
    # Wait for server to start
    sleep 2
    
    # Check if server is running
    if ! curl -s http://localhost:$WEBHOOK_PORT/health > /dev/null; then
        print_error "Failed to start webhook server"
        exit 1
    fi
    
    print_info "Webhook server started (PID: $WEBHOOK_PID)"
}

# Stop webhook server
stop_webhook_server() {
    if [ -n "$WEBHOOK_PID" ]; then
        print_info "Stopping webhook server..."
        kill $WEBHOOK_PID 2>/dev/null || true
        wait $WEBHOOK_PID 2>/dev/null || true
    fi
}

# Test webhook server directly
test_webhook_direct() {
    print_info "Testing webhook server directly..."
    
    # Send test message
    RESPONSE=$(curl -s -w "%{http_code}" -X POST http://localhost:$WEBHOOK_PORT/webhook \
        -H "Content-Type: application/json" \
        -d '{"topic":"test-topic","partition":0,"offset":1,"value":{"test":"data"}}')
    
    HTTP_CODE=${RESPONSE: -3}
    
    if [ "$HTTP_CODE" == "200" ]; then
        print_info "Direct webhook test PASSED"
    else
        print_error "Direct webhook test FAILED (HTTP $HTTP_CODE)"
        return 1
    fi
    
    # Check stats
    STATS=$(curl -s http://localhost:$WEBHOOK_PORT/stats)
    print_info "Webhook stats: $STATS"
}

# Run unit tests
run_unit_tests() {
    print_info "Running unit tests..."
    
    if go test ./internal/dispatcher/... -v -run TestWebhook; then
        print_info "Unit tests PASSED"
    else
        print_error "Unit tests FAILED"
        return 1
    fi
}

# Test retry behavior
test_retry_behavior() {
    print_info "Testing retry behavior..."
    
    if go test ./internal/dispatcher/... -v -run TestWebhookDispatcher_Retry; then
        print_info "Retry behavior test PASSED"
    else
        print_error "Retry behavior test FAILED"
        return 1
    fi
}

# Cleanup function
cleanup() {
    print_info "Cleaning up..."
    stop_webhook_server
}

# Main test flow
main() {
    # Set trap to cleanup on exit
    trap cleanup EXIT
    
    check_dependencies
    
    # Change to consumer-proxy directory
    cd "$(dirname "$0")/.."
    
    # Run unit tests first
    run_unit_tests
    test_retry_behavior
    
    # Start webhook server for integration test
    start_webhook_server
    
    # Test webhook server
    test_webhook_direct
    
    print_info "=========================================="
    print_info "All tests PASSED!"
    print_info "=========================================="
    print_info ""
    print_info "To run full integration test with Kafka:"
    print_info "  1. Start Kafka: docker-compose up kafka"
    print_info "  2. Start consumer proxy:"
    print_info "     DISPATCHER_TYPE=webhook \\"
    print_info "     DISPATCHER_TARGET_URL=http://localhost:$WEBHOOK_PORT/webhook \\"
    print_info "     go run cmd/server/main.go"
    print_info "  3. Produce test message:"
    print_info "     echo '{\"test\":\"message\"}' | kcat -b $KAFKA_BROKERS -t tributary-events -P"
}

# Run main function
main "$@"
