package dispatcher

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/consumer"
)

func TestWebhookDispatcher_Dispatch(t *testing.T) {
	// Create a test server that records requests
	var receivedPayload webhookPayload
	var requestCount int

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		
		if r.Method != http.MethodPost {
			t.Errorf("Expected POST, got %s", r.Method)
		}
		
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("Expected Content-Type application/json, got %s", r.Header.Get("Content-Type"))
		}

		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &receivedPayload)

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	config := EndpointConfig{
		Type:    "webhook",
		URL:     server.URL,
		Timeout: 30000,
		RetryPolicy: RetryPolicy{
			MaxAttempts:    3,
			BackoffType:    "exponential",
			InitialDelayMs: 100,
			MaxDelayMs:     1000,
		},
	}

	d := NewWebhookDispatcher(config)
	defer d.Close()

	msg := consumer.Message{
		Topic:     "test-topic",
		Partition: 0,
		Offset:    42,
		Key:       []byte("test-key"),
		Value:     []byte(`{"test":"data"}`),
		Headers:   map[string]string{"header1": "value1"},
		Timestamp: time.Now().UnixMilli(),
	}

	ctx := context.Background()
	err := d.Dispatch(ctx, msg)
	if err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}

	if requestCount != 1 {
		t.Errorf("Expected 1 request, got %d", requestCount)
	}

	if receivedPayload.Topic != "test-topic" {
		t.Errorf("Expected topic test-topic, got %s", receivedPayload.Topic)
	}

	if receivedPayload.Offset != 42 {
		t.Errorf("Expected offset 42, got %d", receivedPayload.Offset)
	}
}

func TestWebhookDispatcher_RetryOnFailure(t *testing.T) {
	// Create a test server that fails first 2 times
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		if requestCount < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	config := EndpointConfig{
		Type:    "webhook",
		URL:     server.URL,
		Timeout: 30000,
		RetryPolicy: RetryPolicy{
			MaxAttempts:    5,
			BackoffType:    "exponential",
			InitialDelayMs: 50,
			MaxDelayMs:     200,
		},
	}

	d := NewWebhookDispatcher(config)
	defer d.Close()

	msg := consumer.Message{
		Topic:     "test-topic",
		Partition: 0,
		Offset:    1,
		Value:     []byte(`{"test":"data"}`),
	}

	ctx := context.Background()
	err := d.Dispatch(ctx, msg)
	if err != nil {
		t.Fatalf("Dispatch should succeed after retries: %v", err)
	}

	if requestCount != 3 {
		t.Errorf("Expected 3 requests (2 failures + 1 success), got %d", requestCount)
	}
}

func TestWebhookDispatcher_NoRetryOnClientError(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		w.WriteHeader(http.StatusBadRequest) // 4xx error - should not retry
	}))
	defer server.Close()

	config := EndpointConfig{
		Type:    "webhook",
		URL:     server.URL,
		Timeout: 30000,
		RetryPolicy: RetryPolicy{
			MaxAttempts:    5,
			BackoffType:    "exponential",
			InitialDelayMs: 50,
			MaxDelayMs:     200,
		},
	}

	d := NewWebhookDispatcher(config)
	defer d.Close()

	msg := consumer.Message{
		Topic:     "test-topic",
		Partition: 0,
		Offset:    1,
		Value:     []byte(`{"test":"data"}`),
	}

	ctx := context.Background()
	err := d.Dispatch(ctx, msg)
	if err == nil {
		t.Fatal("Expected error for 4xx response")
	}

	if requestCount != 1 {
		t.Errorf("Expected 1 request (no retry on 4xx), got %d", requestCount)
	}
}

func TestCalculateBackoff(t *testing.T) {
	tests := []struct {
		name         string
		attempt      int
		initialDelay time.Duration
		maxDelay     time.Duration
		backoffType  string
		expectedMin  time.Duration
	}{
		{
			name:         "exponential first attempt",
			attempt:      1,
			initialDelay: 100 * time.Millisecond,
			maxDelay:     10 * time.Second,
			backoffType:  "exponential",
			expectedMin:  100 * time.Millisecond,
		},
		{
			name:         "exponential second attempt",
			attempt:      2,
			initialDelay: 100 * time.Millisecond,
			maxDelay:     10 * time.Second,
			backoffType:  "exponential",
			expectedMin:  200 * time.Millisecond,
		},
		{
			name:         "exponential third attempt",
			attempt:      3,
			initialDelay: 100 * time.Millisecond,
			maxDelay:     10 * time.Second,
			backoffType:  "exponential",
			expectedMin:  400 * time.Millisecond,
		},
		{
			name:         "linear second attempt",
			attempt:      2,
			initialDelay: 100 * time.Millisecond,
			maxDelay:     10 * time.Second,
			backoffType:  "linear",
			expectedMin:  200 * time.Millisecond,
		},
		{
			name:         "respects max delay",
			attempt:      10,
			initialDelay: 1 * time.Second,
			maxDelay:     5 * time.Second,
			backoffType:  "exponential",
			expectedMin:  5 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			delay := calculateBackoff(tt.attempt, tt.initialDelay, tt.maxDelay, tt.backoffType)
			if delay < tt.expectedMin {
				t.Errorf("Expected delay >= %v, got %v", tt.expectedMin, delay)
			}
			if delay > tt.maxDelay {
				t.Errorf("Expected delay <= %v, got %v", tt.maxDelay, delay)
			}
		})
	}
}
