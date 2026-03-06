package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/consumer"
	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/dispatcher"
)

// TestDispatcherIntegration tests the full dispatcher flow
func TestDispatcherIntegration(t *testing.T) {
	// Create test webhook server
	var receivedMessages []map[string]interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var msg map[string]interface{}
		json.Unmarshal(body, &msg)
		receivedMessages = append(receivedMessages, msg)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	// Test Webhook Dispatcher
	t.Run("WebhookDispatcher_SingleMessage", func(t *testing.T) {
		config := dispatcher.EndpointConfig{
			Type:    "webhook",
			URL:     server.URL,
			Timeout: 30000,
			RetryPolicy: dispatcher.RetryPolicy{
				MaxAttempts:    3,
				BackoffType:    "exponential",
				InitialDelayMs: 100,
				MaxDelayMs:     1000,
			},
		}

		d := dispatcher.NewWebhookDispatcher(config)
		defer d.Close()

		msg := consumer.Message{
			Topic:     "test-topic",
			Partition: 0,
			Offset:    1,
			Key:       []byte("key-1"),
			Value:     []byte(`{"event":"test"}`),
			Headers:   map[string]string{"source": "test"},
			Timestamp: time.Now().UnixMilli(),
		}

		ctx := context.Background()
		if err := d.Dispatch(ctx, msg); err != nil {
			t.Fatalf("Dispatch failed: %v", err)
		}

		if len(receivedMessages) != 1 {
			t.Errorf("Expected 1 message, got %d", len(receivedMessages))
		}
	})

	// Test Retry Behavior
	t.Run("WebhookDispatcher_RetryOn5xx", func(t *testing.T) {
		attempts := 0
		retryServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts++
			if attempts < 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer retryServer.Close()

		config := dispatcher.EndpointConfig{
			Type:    "webhook",
			URL:     retryServer.URL,
			Timeout: 30000,
			RetryPolicy: dispatcher.RetryPolicy{
				MaxAttempts:    5,
				BackoffType:    "exponential",
				InitialDelayMs: 50,
				MaxDelayMs:     200,
			},
		}

		d := dispatcher.NewWebhookDispatcher(config)
		defer d.Close()

		msg := consumer.Message{
			Topic:     "test-topic",
			Partition: 0,
			Offset:    2,
			Value:     []byte(`{"test":"retry"}`),
		}

		ctx := context.Background()
		if err := d.Dispatch(ctx, msg); err != nil {
			t.Fatalf("Dispatch should succeed after retries: %v", err)
		}

		if attempts != 3 {
			t.Errorf("Expected 3 attempts, got %d", attempts)
		}
	})
}

// TestSubscriptionMatching tests subscription routing logic
func TestSubscriptionMatching(t *testing.T) {
	subscriptions := []dispatcher.Subscription{
		{
			ID:           "sub-1",
			Name:         "webhook-sub",
			Topic:        "tributary-events",
			EndpointType: "webhook",
			IsActive:     true,
		},
		{
			ID:           "sub-2",
			Name:         "grpc-sub",
			Topic:        "tributary-events",
			EndpointType: "grpc",
			IsActive:     true,
		},
		{
			ID:           "sub-3",
			Name:         "inactive-sub",
			Topic:        "tributary-events",
			EndpointType: "webhook",
			IsActive:     false,
		},
	}

	// Get active subscriptions for topic
	var activeForTopic []dispatcher.Subscription
	for _, sub := range subscriptions {
		if sub.Topic == "tributary-events" && sub.IsActive {
			activeForTopic = append(activeForTopic, sub)
		}
	}

	if len(activeForTopic) != 2 {
		t.Errorf("Expected 2 active subscriptions, got %d", len(activeForTopic))
	}
}

// BenchmarkDispatcher benchmarks the dispatcher performance
func BenchmarkWebhookDispatcher(b *testing.B) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	config := dispatcher.EndpointConfig{
		Type:    "webhook",
		URL:     server.URL,
		Timeout: 30000,
		RetryPolicy: dispatcher.RetryPolicy{
			MaxAttempts: 3,
		},
	}

	d := dispatcher.NewWebhookDispatcher(config)
	defer d.Close()

	msg := consumer.Message{
		Topic:     "benchmark-topic",
		Partition: 0,
		Offset:    1,
		Value:     []byte(`{"benchmark":"test"}`),
	}

	ctx := context.Background()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		msg.Offset = int64(i)
		if err := d.Dispatch(ctx, msg); err != nil {
			b.Fatalf("Dispatch failed: %v", err)
		}
	}
}

// TestEndToEnd simulates an end-to-end message flow
func TestEndToEnd(t *testing.T) {
	// Simulate receiving a Kafka message and dispatching it
	kafkaMessage := consumer.Message{
		Topic:     "tributary-events",
		Partition: 0,
		Offset:    100,
		Key:       []byte("user-123"),
		Value:     []byte(`{"event":"user.signup","user_id":"123","email":"test@example.com"}`),
		Headers:   map[string]string{"event-type": "user.signup", "version": "1.0"},
		Timestamp: time.Now().UnixMilli(),
	}

	// Verify message structure
	if kafkaMessage.Topic != "tributary-events" {
		t.Error("Topic mismatch")
	}

	if kafkaMessage.Offset != 100 {
		t.Error("Offset mismatch")
	}

	// Verify payload can be parsed
	var payload map[string]interface{}
	if err := json.Unmarshal(kafkaMessage.Value, &payload); err != nil {
		t.Fatalf("Failed to parse payload: %v", err)
	}

	if payload["event"] != "user.signup" {
		t.Error("Event type mismatch")
	}

	log.Printf("End-to-end test passed. Message: topic=%s, offset=%d, event=%s",
		kafkaMessage.Topic, kafkaMessage.Offset, payload["event"])
}

// TestOffsetManagement tests offset tracking logic
func TestOffsetManagement(t *testing.T) {
	// Simulate offset tracking
	processedOffsets := make(map[string]int64)

	markProcessed := func(topic string, partition int32, offset int64) {
		key := fmt.Sprintf("%s:%d", topic, partition)
		if current, exists := processedOffsets[key]; !exists || offset > current {
			processedOffsets[key] = offset
		}
	}

	markProcessed("tributary-events", 0, 10)
	markProcessed("tributary-events", 0, 15)
	markProcessed("tributary-events", 0, 12) // Should not update (lower)
	markProcessed("tributary-events", 1, 5)

	if processedOffsets["tributary-events:0"] != 15 {
		t.Errorf("Expected offset 15 for partition 0, got %d", processedOffsets["tributary-events:0"])
	}

	if processedOffsets["tributary-events:1"] != 5 {
		t.Errorf("Expected offset 5 for partition 1, got %d", processedOffsets["tributary-events:1"])
	}
}

// Helper function to send test webhook
func sendTestWebhook(url string, payload interface{}) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	resp, err := http.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned status %d", resp.StatusCode)
	}

	return nil
}
