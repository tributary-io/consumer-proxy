package subscription

import (
	"context"
	"testing"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/dispatcher"
	"github.com/stretchr/testify/assert"
)

func TestMemoryRepository_GetActiveSubscriptions(t *testing.T) {
	subscriptions := []dispatcher.Subscription{
		{
			ID:           "sub-1",
			Name:         "active-webhook",
			Topic:        "tributary-events",
			EndpointType: "webhook",
			IsActive:     true,
		},
		{
			ID:           "sub-2",
			Name:         "inactive-webhook",
			Topic:        "tributary-events",
			EndpointType: "webhook",
			IsActive:     false,
		},
		{
			ID:           "sub-3",
			Name:         "active-grpc",
			Topic:        "other-topic",
			EndpointType: "grpc",
			IsActive:     true,
		},
	}

	repo := NewMemoryRepository(subscriptions)
	ctx := context.Background()

	// Get active subscriptions for tributary-events
	subs, err := repo.GetActiveSubscriptions(ctx, "tributary-events")
	assert.NoError(t, err)
	assert.Len(t, subs, 1)
	assert.Equal(t, "sub-1", subs[0].ID)

	// Get active subscriptions for other-topic
	subs, err = repo.GetActiveSubscriptions(ctx, "other-topic")
	assert.NoError(t, err)
	assert.Len(t, subs, 1)
	assert.Equal(t, "sub-3", subs[0].ID)

	// Get active subscriptions for non-existent topic
	subs, err = repo.GetActiveSubscriptions(ctx, "non-existent")
	assert.NoError(t, err)
	assert.Len(t, subs, 0)
}

func TestMemoryRepository_GetAllActiveSubscriptions(t *testing.T) {
	subscriptions := []dispatcher.Subscription{
		{
			ID:           "sub-1",
			Name:         "active-webhook",
			Topic:        "topic-1",
			EndpointType: "webhook",
			IsActive:     true,
		},
		{
			ID:           "sub-2",
			Name:         "inactive-webhook",
			Topic:        "topic-2",
			EndpointType: "webhook",
			IsActive:     false,
		},
		{
			ID:           "sub-3",
			Name:         "active-grpc",
			Topic:        "topic-3",
			EndpointType: "grpc",
			IsActive:     true,
		},
	}

	repo := NewMemoryRepository(subscriptions)
	ctx := context.Background()

	// Get all active subscriptions
	subs, err := repo.GetAllActiveSubscriptions(ctx)
	assert.NoError(t, err)
	assert.Len(t, subs, 2) // Only active ones

	// Verify IDs
	ids := make(map[string]bool)
	for _, sub := range subs {
		ids[sub.ID] = true
	}
	assert.True(t, ids["sub-1"])
	assert.True(t, ids["sub-3"])
	assert.False(t, ids["sub-2"]) // inactive
}

func TestMemoryRepository_Close(t *testing.T) {
	repo := NewMemoryRepository([]dispatcher.Subscription{})
	err := repo.Close()
	assert.NoError(t, err)
}

func TestSubscription_FilterByEndpointType(t *testing.T) {
	subscriptions := []dispatcher.Subscription{
		{
			ID:           "sub-1",
			Name:         "webhook-1",
			Topic:        "tributary-events",
			EndpointType: "webhook",
			IsActive:     true,
		},
		{
			ID:           "sub-2",
			Name:         "webhook-2",
			Topic:        "tributary-events",
			EndpointType: "webhook",
			IsActive:     true,
		},
		{
			ID:           "sub-3",
			Name:         "grpc-1",
			Topic:        "tributary-events",
			EndpointType: "grpc",
			IsActive:     true,
		},
	}

	// Filter webhook subscriptions
	var webhookSubs []dispatcher.Subscription
	for _, sub := range subscriptions {
		if sub.EndpointType == "webhook" {
			webhookSubs = append(webhookSubs, sub)
		}
	}

	assert.Len(t, webhookSubs, 2)
	assert.Equal(t, "sub-1", webhookSubs[0].ID)
	assert.Equal(t, "sub-2", webhookSubs[1].ID)
}

func TestSubscription_WithEndpointConfig(t *testing.T) {
	sub := dispatcher.Subscription{
		ID:             "sub-1",
		Name:           "test-sub",
		Topic:          "tributary-events",
		EndpointType:   "webhook",
		EndpointConfig: dispatcher.EndpointConfig{
			Type:    "webhook",
			URL:     "https://example.com/webhook",
			Timeout: 30000,
			RetryPolicy: dispatcher.RetryPolicy{
				MaxAttempts:    5,
				BackoffType:    "exponential",
				InitialDelayMs: 500,
				MaxDelayMs:     60000,
			},
			Headers: map[string]string{
				"Authorization": "Bearer token123",
				"X-Custom":      "value",
			},
		},
		IsActive: true,
	}

	assert.Equal(t, "https://example.com/webhook", sub.EndpointConfig.URL)
	assert.Equal(t, 30000, sub.EndpointConfig.Timeout)
	assert.Equal(t, 5, sub.EndpointConfig.RetryPolicy.MaxAttempts)
	assert.Equal(t, "exponential", sub.EndpointConfig.RetryPolicy.BackoffType)
	assert.Equal(t, "Bearer token123", sub.EndpointConfig.Headers["Authorization"])
}
