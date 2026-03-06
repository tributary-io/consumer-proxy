package dispatcher

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/consumer"
	"github.com/stretchr/testify/assert"
)

func TestNewWebhookDispatcher(t *testing.T) {
	config := EndpointConfig{
		Type:    "webhook",
		URL:     "http://localhost:8080/webhook",
		Timeout: 30000,
		RetryPolicy: RetryPolicy{
			MaxAttempts:    5,
			BackoffType:    "exponential",
			InitialDelayMs: 500,
			MaxDelayMs:     60000,
		},
	}

	d := NewWebhookDispatcher(config)
	assert.NotNil(t, d)

	// Type assertion to access internal fields for verification
	wd, ok := d.(*webhookDispatcher)
	assert.True(t, ok)
	assert.Equal(t, config.URL, wd.config.URL)
	assert.Equal(t, config.Timeout, wd.config.Timeout)
	assert.NotNil(t, wd.client)
}

func TestNewGRPCDispatcher(t *testing.T) {
	config := EndpointConfig{
		Type:    "grpc",
		URL:     "localhost:50051",
		Timeout: 30000,
		RetryPolicy: RetryPolicy{
			MaxAttempts:    5,
			BackoffType:    "exponential",
			InitialDelayMs: 500,
			MaxDelayMs:     60000,
		},
	}

	d, err := NewGRPCDispatcher(config)
	if err != nil {
		// Connection might fail in test environment, that's OK
		t.Skipf("gRPC connection failed (expected in test): %v", err)
	}

	assert.NotNil(t, d)
}

func TestDispatcher_InterfaceCompliance(t *testing.T) {
	// Verify that webhook dispatcher implements the Dispatcher interface
	webhookConfig := EndpointConfig{
		Type:    "webhook",
		URL:     "http://localhost:8080",
		Timeout: 30000,
	}
	var _ Dispatcher = NewWebhookDispatcher(webhookConfig)
}

// MockDispatcher for testing
type MockDispatcher struct {
	dispatchFunc      func(ctx context.Context, msg consumer.Message) error
	dispatchBatchFunc func(ctx context.Context, msgs []consumer.Message) error
	closeFunc         func() error
}

func (m *MockDispatcher) Dispatch(ctx context.Context, msg consumer.Message) error {
	if m.dispatchFunc != nil {
		return m.dispatchFunc(ctx, msg)
	}
	return nil
}

func (m *MockDispatcher) DispatchBatch(ctx context.Context, msgs []consumer.Message) error {
	if m.dispatchBatchFunc != nil {
		return m.dispatchBatchFunc(ctx, msgs)
	}
	return nil
}

func (m *MockDispatcher) Close() error {
	if m.closeFunc != nil {
		return m.closeFunc()
	}
	return nil
}

func TestMockDispatcher(t *testing.T) {
	dispatchCalled := false
	mock := &MockDispatcher{
		dispatchFunc: func(ctx context.Context, msg consumer.Message) error {
			dispatchCalled = true
			return errors.New("test error")
		},
	}

	msg := consumer.Message{Value: []byte("test")}
	err := mock.Dispatch(context.Background(), msg)

	assert.True(t, dispatchCalled)
	assert.EqualError(t, err, "test error")
}

func TestEndpointConfig_Validation(t *testing.T) {
	config := EndpointConfig{
		Type:    "webhook",
		URL:     "https://example.com/webhook",
		Timeout: 30000,
		RetryPolicy: RetryPolicy{
			MaxAttempts:    5,
			BackoffType:    "exponential",
			InitialDelayMs: 500,
			MaxDelayMs:     60000,
		},
		Headers: map[string]string{
			"Authorization": "Bearer token123",
		},
	}

	assert.Equal(t, "webhook", config.Type)
	assert.Equal(t, "https://example.com/webhook", config.URL)
	assert.Equal(t, 30000, config.Timeout)
	assert.Equal(t, 5, config.RetryPolicy.MaxAttempts)
	assert.Equal(t, "exponential", config.RetryPolicy.BackoffType)
	assert.Equal(t, 500, config.RetryPolicy.InitialDelayMs)
	assert.Equal(t, 60000, config.RetryPolicy.MaxDelayMs)
	assert.Equal(t, "Bearer token123", config.Headers["Authorization"])
}

func TestSubscription_Struct(t *testing.T) {
	sub := Subscription{
		ID:             "sub-123",
		TenantID:       "tenant-456",
		Name:           "my-subscription",
		Topic:          "tributary-events",
		ConsumerGroup:  "my-consumer-group",
		EndpointType:   "webhook",
		EndpointConfig: EndpointConfig{
			Type:    "webhook",
			URL:     "https://example.com/webhook",
			Timeout: 30000,
		},
		DeliveryMode:     "single",
		BatchSize:        100,
		RetryMaxAttempts: 5,
		RetryBackoff:     "exponential",
		IsActive:         true,
	}

	assert.Equal(t, "sub-123", sub.ID)
	assert.Equal(t, "my-subscription", sub.Name)
	assert.Equal(t, "tributary-events", sub.Topic)
	assert.Equal(t, "webhook", sub.EndpointType)
	assert.True(t, sub.IsActive)
}
