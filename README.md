# Tributary Consumer Proxy

The Consumer Proxy is responsible for consuming messages from Kafka and dispatching them to registered webhook or gRPC endpoints.

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────────┐
│   Kafka     │────▶│   Consumer   │────▶│  Dispatchers    │
│  (Topics)   │     │    Proxy     │     │ (Webhook/gRPC)  │
└─────────────┘     └──────────────┘     └─────────────────┘
                            │                      │
                            ▼                      ▼
                    ┌──────────────┐        ┌─────────────┐
                    │   Offset     │        │ Subscribers │
                    │   Manager    │        │  (Webhook   │
                    │              │        │  Endpoints) │
                    └──────────────┘        └─────────────┘
                            │
                            ▼
                    ┌──────────────┐
                    │ Subscription │
                    │  Repository  │
                    │ (PostgreSQL) │
                    └──────────────┘
```

## Components

### 1. Dispatcher Interface (`internal/dispatcher/dispatcher.go`)

Common interface for all dispatchers:

```go
type Dispatcher interface {
    Dispatch(ctx context.Context, msg consumer.Message) error
    DispatchBatch(ctx context.Context, msgs []consumer.Message) error
    Close() error
}
```

### 2. Webhook Dispatcher (`internal/dispatcher/webhook.go`)

- **HTTP POST** to registered webhook URLs
- **Retry logic** with exponential backoff (max 5 attempts)
- **Timeout handling** (30s default)
- **Logging** of delivery attempts and failures
- **No retry on 4xx errors** (client errors)
- **Custom headers** support

Features:
- Configurable retry policy (exponential or linear backoff)
- Automatic retry on 5xx server errors
- Immediate fail on 4xx client errors
- X-Tributary-* headers for metadata

### 3. gRPC Dispatcher (`internal/dispatcher/grpc.go`)

- **gRPC client** to call registered endpoints
- **Protobuf** message delivery
- **Connection pooling** with keepalive
- **Auto-reconnection** on connection failure
- **Retry on failure**

Uses the proto definition:
```protobuf
service MessageReceiver {
  rpc ReceiveMessage(ReceiveMessageRequest) returns (ReceiveMessageResponse);
  rpc ReceiveBatch(ReceiveBatchRequest) returns (ReceiveBatchResponse);
}
```

### 4. Consumer (`internal/consumer/consumer.go`)

- Consumes messages from Kafka
- Routes messages to appropriate dispatchers based on subscriptions
- Integrates with offset manager
- Supports multiple subscriptions per topic

### 5. Offset Manager (`internal/offset/manager.go`)

- Tracks processed offsets
- Commits offsets to Kafka only on successful delivery
- Background periodic commits (every 5s)
- Manual offset management (auto-commit disabled)

### 6. Subscription Repository (`internal/subscription/repository.go`)

- PostgreSQL repository for subscriptions
- In-memory fallback for testing
- Reads from `subscriptions` table with `endpoint_config` JSONB

## Configuration

Environment variables:

```bash
# Kafka
KAFKA_BROKERS=localhost:9092
KAFKA_GROUP_ID=tributary-consumer-proxy
KAFKA_AUTO_OFFSET_RESET=earliest

# Dispatcher
DISPATCHER_TYPE=webhook          # or "grpc"
DISPATCHER_TARGET_URL=http://localhost:8080/webhook
DISPATCHER_TIMEOUT=30s
DISPATCHER_RETRY_COUNT=5

# Offset Store
OFFSET_STORE_TYPE=postgres       # or "kafka"
OFFSET_STORE_DSN=postgresql://user:pass@localhost/tributary

# Server
SERVER_PORT=8081
```

## Database Schema

Subscriptions table:

```sql
CREATE TABLE subscriptions (
    id UUID PRIMARY KEY,
    tenant_id UUID REFERENCES tenants(id),
    name VARCHAR(255),
    topic_id UUID REFERENCES topics(id),
    consumer_group VARCHAR(255),
    endpoint_type VARCHAR(50),      -- 'webhook' or 'grpc'
    endpoint_config JSONB,          -- {url, headers, timeout, retry_policy}
    delivery_mode VARCHAR(50),      -- 'single', 'batch', 'stream'
    batch_size INTEGER,
    retry_max_attempts INTEGER DEFAULT 5,
    retry_backoff VARCHAR(50) DEFAULT 'exponential',
    retry_initial_delay_ms INTEGER DEFAULT 500,
    retry_max_delay_ms INTEGER DEFAULT 60000,
    is_active BOOLEAN DEFAULT true
);
```

## Webhook Payload Format

```json
{
  "topic": "tributary-events",
  "partition": 0,
  "offset": 42,
  "key": "user-123",
  "value": {"event": "user.signup", "user_id": "123"},
  "headers": {"source": "api", "version": "1.0"},
  "timestamp": 1709712000000
}
```

HTTP Headers:
- `Content-Type: application/json`
- `X-Tributary-Source: consumer-proxy`
- `X-Tributary-Topic: tributary-events`
- `X-Tributary-Partition: 0`
- `X-Tributary-Offset: 42`

## Testing

### Unit Tests

```bash
cd impl/consumer-proxy
go test ./internal/dispatcher/... -v
```

### Test Webhook Server

Run the test webhook server:

```bash
cd impl/consumer-proxy/test
go run webhook_server.go
```

This starts a server on port 8080 with endpoints:
- `POST /webhook` - Receives webhook messages
- `GET /health` - Health check
- `GET /stats` - Message statistics

### Integration Test

```bash
# Terminal 1: Start test webhook server
go run test/webhook_server.go

# Terminal 2: Start consumer proxy with webhook dispatcher
DISPATCHER_TYPE=webhook \
DISPATCHER_TARGET_URL=http://localhost:8080/webhook \
go run cmd/server/main.go

# Terminal 3: Produce test messages to Kafka
echo '{"test":"message"}' | kcat -b localhost:9092 -t tributary-events -P
```

## Retry Behavior

### Exponential Backoff

| Attempt | Delay (initial=500ms, max=60s) |
|---------|-------------------------------|
| 1       | 500ms                         |
| 2       | 1000ms                        |
| 3       | 2000ms                        |
| 4       | 4000ms                        |
| 5       | 8000ms                        |

### Linear Backoff

| Attempt | Delay (initial=500ms) |
|---------|----------------------|
| 1       | 500ms                |
| 2       | 1000ms               |
| 3       | 1500ms               |

## Offset Management Flow

```
1. Consumer receives message from Kafka
2. Consumer looks up subscriptions for the topic
3. For each subscription:
   a. Get or create dispatcher for endpoint type
   b. Dispatch message with retry logic
4. If ALL dispatches succeed:
   a. Mark offset as processed
   b. Commit offset to Kafka
5. If ANY dispatch fails:
   a. Log failure
   b. Do NOT commit offset
   c. Message will be redelivered
```

## Error Handling

### Webhook Dispatcher

- **2xx responses**: Success, commit offset
- **4xx responses**: Client error, no retry, commit offset (message is bad)
- **5xx responses**: Server error, retry with backoff
- **Network errors**: Retry with backoff
- **Timeout**: Retry with backoff

### gRPC Dispatcher

- **Success response**: Commit offset
- **Error with retry=true**: Retry with backoff
- **Error with retry=false**: No retry, commit offset
- **Connection error**: Reconnect and retry

## Deployment

### Docker

```bash
docker build -t tributary-consumer-proxy .
docker run -e KAFKA_BROKERS=kafka:9092 \
           -e DISPATCHER_TYPE=webhook \
           -e DISPATCHER_TARGET_URL=http://webhook:8080/webhook \
           tributary-consumer-proxy
```

### Kubernetes

See `k8s/consumer-proxy-deployment.yaml` for K8s deployment configuration.

## Monitoring

Log patterns to watch:

```
# Successful delivery
[WebhookDispatcher] Successfully delivered message to ...
[GRPCDispatcher] Successfully delivered message to ...

# Retry attempts
[WebhookDispatcher] Delivery attempt X/Y failed for ...
[WebhookDispatcher] Retrying in ...

# Offset commits
[OffsetManager] Marked offset X for topic:partition
[OffsetManager] Committed X offsets

# Errors
[Consumer] Error handling message: ...
[Consumer] Failed to dispatch to subscription ...
```

## TODO / Future Improvements

1. **Dead Letter Queue (DLQ)**: Move failed messages after max retries
2. **Batching**: Support batch delivery for high-throughput scenarios
3. **Metrics**: Prometheus metrics for delivery latency, success rate
4. **Circuit Breaker**: Pause delivery to failing endpoints
5. **Schema Validation**: Validate message schemas before dispatch
6. **Webhook Signatures**: HMAC signature verification for webhooks
