package dispatcher

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"time"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/consumer"
)

// webhookDispatcher implements HTTP POST delivery to webhook endpoints
type webhookDispatcher struct {
	config EndpointConfig
	client *http.Client
}

// NewWebhookDispatcher creates a new webhook dispatcher with the given configuration
func NewWebhookDispatcher(config EndpointConfig) Dispatcher {
	timeout := time.Duration(config.Timeout) * time.Millisecond
	if timeout == 0 {
		timeout = 30 * time.Second
	}

	return &webhookDispatcher{
		config: config,
		client: &http.Client{
			Timeout: timeout,
		},
	}
}

// webhookPayload represents the JSON payload sent to webhook endpoints
type webhookPayload struct {
	Topic     string            `json:"topic"`
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
	Key       string            `json:"key,omitempty"`
	Value     json.RawMessage   `json:"value"`
	Headers   map[string]string `json:"headers,omitempty"`
	Timestamp int64             `json:"timestamp"`
}

// Dispatch sends a single message to the webhook endpoint with retry logic
func (d *webhookDispatcher) Dispatch(ctx context.Context, msg consumer.Message) error {
	payload := webhookPayload{
		Topic:     msg.Topic,
		Partition: msg.Partition,
		Offset:    msg.Offset,
		Key:       string(msg.Key),
		Value:     msg.Value,
		Headers:   msg.Headers,
		Timestamp: msg.Timestamp,
	}

	return d.dispatchWithRetry(ctx, payload)
}

// DispatchBatch sends multiple messages to the webhook endpoint
func (d *webhookDispatcher) DispatchBatch(ctx context.Context, msgs []consumer.Message) error {
	payloads := make([]webhookPayload, len(msgs))
	for i, msg := range msgs {
		payloads[i] = webhookPayload{
			Topic:     msg.Topic,
			Partition: msg.Partition,
			Offset:    msg.Offset,
			Key:       string(msg.Key),
			Value:     msg.Value,
			Headers:   msg.Headers,
			Timestamp: msg.Timestamp,
		}
	}

	return d.dispatchBatchWithRetry(ctx, payloads)
}

// Close cleans up the dispatcher resources
func (d *webhookDispatcher) Close() error {
	d.client.CloseIdleConnections()
	return nil
}

// dispatchWithRetry attempts to deliver a message with exponential backoff
func (d *webhookDispatcher) dispatchWithRetry(ctx context.Context, payload webhookPayload) error {
	maxAttempts := d.config.RetryPolicy.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = 5
	}

	initialDelay := time.Duration(d.config.RetryPolicy.InitialDelayMs) * time.Millisecond
	if initialDelay == 0 {
		initialDelay = 500 * time.Millisecond
	}

	maxDelay := time.Duration(d.config.RetryPolicy.MaxDelayMs) * time.Millisecond
	if maxDelay == 0 {
		maxDelay = 60 * time.Second
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := d.doDispatch(ctx, payload)
		if err == nil {
			log.Printf("[WebhookDispatcher] Successfully delivered message to %s (attempt %d/%d)",
				d.config.URL, attempt, maxAttempts)
			return nil
		}

		lastErr = err
		log.Printf("[WebhookDispatcher] Delivery attempt %d/%d failed for %s: %v",
			attempt, maxAttempts, d.config.URL, err)

		// Don't retry on 4xx errors (client errors)
		if isClientError(err) {
			log.Printf("[WebhookDispatcher] Not retrying due to client error (4xx)")
			return fmt.Errorf("webhook delivery failed: %w", err)
		}

		// Don't sleep after the last attempt
		if attempt < maxAttempts {
			delay := calculateBackoff(attempt, initialDelay, maxDelay, d.config.RetryPolicy.BackoffType)
			log.Printf("[WebhookDispatcher] Retrying in %v...", delay)

			select {
			case <-time.After(delay):
				// Continue to next attempt
			case <-ctx.Done():
				return fmt.Errorf("context cancelled during retry: %w", ctx.Err())
			}
		}
	}

	return fmt.Errorf("webhook delivery failed after %d attempts: %w", maxAttempts, lastErr)
}

// dispatchBatchWithRetry attempts to deliver a batch with retry logic
func (d *webhookDispatcher) dispatchBatchWithRetry(ctx context.Context, payloads []webhookPayload) error {
	maxAttempts := d.config.RetryPolicy.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = 5
	}

	initialDelay := time.Duration(d.config.RetryPolicy.InitialDelayMs) * time.Millisecond
	if initialDelay == 0 {
		initialDelay = 500 * time.Millisecond
	}

	maxDelay := time.Duration(d.config.RetryPolicy.MaxDelayMs) * time.Millisecond
	if maxDelay == 0 {
		maxDelay = 60 * time.Second
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := d.doDispatchBatch(ctx, payloads)
		if err == nil {
			log.Printf("[WebhookDispatcher] Successfully delivered batch of %d messages to %s (attempt %d/%d)",
				len(payloads), d.config.URL, attempt, maxAttempts)
			return nil
		}

		lastErr = err
		log.Printf("[WebhookDispatcher] Batch delivery attempt %d/%d failed for %s: %v",
			attempt, maxAttempts, d.config.URL, err)

		if isClientError(err) {
			log.Printf("[WebhookDispatcher] Not retrying due to client error (4xx)")
			return fmt.Errorf("webhook batch delivery failed: %w", err)
		}

		if attempt < maxAttempts {
			delay := calculateBackoff(attempt, initialDelay, maxDelay, d.config.RetryPolicy.BackoffType)
			log.Printf("[WebhookDispatcher] Retrying in %v...", delay)

			select {
			case <-time.After(delay):
				// Continue
			case <-ctx.Done():
				return fmt.Errorf("context cancelled during retry: %w", ctx.Err())
			}
		}
	}

	return fmt.Errorf("webhook batch delivery failed after %d attempts: %w", maxAttempts, lastErr)
}

// doDispatch performs the actual HTTP POST request
func (d *webhookDispatcher) doDispatch(ctx context.Context, payload webhookPayload) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.config.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tributary-Source", "consumer-proxy")
	req.Header.Set("X-Tributary-Topic", payload.Topic)
	req.Header.Set("X-Tributary-Partition", fmt.Sprintf("%d", payload.Partition))
	req.Header.Set("X-Tributary-Offset", fmt.Sprintf("%d", payload.Offset))

	// Add custom headers from config
	for key, value := range d.config.Headers {
		req.Header.Set(key, value)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	// Success: 2xx status codes
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	// Client errors (4xx): Don't retry
	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		return &clientError{statusCode: resp.StatusCode}
	}

	// Server errors (5xx) and others: Retry
	return fmt.Errorf("HTTP error %d", resp.StatusCode)
}

// doDispatchBatch performs the actual HTTP POST for batch messages
func (d *webhookDispatcher) doDispatchBatch(ctx context.Context, payloads []webhookPayload) error {
	body, err := json.Marshal(payloads)
	if err != nil {
		return fmt.Errorf("failed to marshal batch payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.config.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tributary-Source", "consumer-proxy")
	req.Header.Set("X-Tributary-Batch-Size", fmt.Sprintf("%d", len(payloads)))

	for key, value := range d.config.Headers {
		req.Header.Set(key, value)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		return &clientError{statusCode: resp.StatusCode}
	}

	return fmt.Errorf("HTTP error %d", resp.StatusCode)
}

// clientError represents a non-retryable client error
type clientError struct {
	statusCode int
}

func (e *clientError) Error() string {
	return fmt.Sprintf("client error: HTTP %d", e.statusCode)
}

func isClientError(err error) bool {
	_, ok := err.(*clientError)
	return ok
}

// calculateBackoff computes the delay for the next retry attempt
func calculateBackoff(attempt int, initialDelay, maxDelay time.Duration, backoffType string) time.Duration {
	var delay time.Duration

	switch backoffType {
	case "linear":
		delay = initialDelay * time.Duration(attempt)
	case "exponential", "": // Default to exponential
		delay = initialDelay * time.Duration(math.Pow(2, float64(attempt-1)))
	default:
		delay = initialDelay * time.Duration(math.Pow(2, float64(attempt-1)))
	}

	if delay > maxDelay {
		delay = maxDelay
	}

	return delay
}
