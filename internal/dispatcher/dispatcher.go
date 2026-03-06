package dispatcher

import (
	"context"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/consumer"
)

// Dispatcher defines the interface for message dispatchers
type Dispatcher interface {
	// Dispatch sends a single message to the configured endpoint
	Dispatch(ctx context.Context, msg consumer.Message) error
	// DispatchBatch sends a batch of messages to the configured endpoint
	DispatchBatch(ctx context.Context, msgs []consumer.Message) error
	// Close cleans up any resources used by the dispatcher
	Close() error
}

// EndpointConfig holds configuration for a dispatch endpoint
type EndpointConfig struct {
	Type           string                 `json:"type"`            // "webhook" or "grpc"
	URL            string                 `json:"url"`             // Endpoint URL
	RetryPolicy    RetryPolicy            `json:"retry_policy"`    // Retry configuration
	Timeout        int                    `json:"timeout_ms"`      // Timeout in milliseconds
	Headers        map[string]string      `json:"headers"`         // Additional headers for webhook
	Extra          map[string]interface{} `json:"extra,omitempty"` // Extra config for specific dispatchers
}

// RetryPolicy defines retry behavior
type RetryPolicy struct {
	MaxAttempts      int    `json:"max_attempts"`       // Maximum retry attempts
	BackoffType      string `json:"backoff_type"`       // "exponential" or "linear"
	InitialDelayMs   int    `json:"initial_delay_ms"`   // Initial delay between retries
	MaxDelayMs       int    `json:"max_delay_ms"`       // Maximum delay between retries
}

// Subscription represents a consumer subscription from the database
type Subscription struct {
	ID               string                 `json:"id"`
	TenantID         string                 `json:"tenant_id"`
	Name             string                 `json:"name"`
	Topic            string                 `json:"topic"`
	ConsumerGroup    string                 `json:"consumer_group"`
	EndpointType     string                 `json:"endpoint_type"`
	EndpointConfig   EndpointConfig         `json:"endpoint_config"`
	DeliveryMode     string                 `json:"delivery_mode"`
	BatchSize        int                    `json:"batch_size"`
	RetryMaxAttempts int                    `json:"retry_max_attempts"`
	RetryBackoff     string                 `json:"retry_backoff"`
	RetryInitialDelayMs int                 `json:"retry_initial_delay_ms"`
	RetryMaxDelayMs  int                    `json:"retry_max_delay_ms"`
	IsActive         bool                   `json:"is_active"`
}
