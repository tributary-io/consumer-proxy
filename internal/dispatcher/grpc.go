package dispatcher

import (
	"context"
	"fmt"
	"log"
	"math"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/consumer"
	consumerv1 "github.com/ramizmehran/tributary/impl/consumer-proxy/proto"
)

// grpcDispatcher implements gRPC delivery to consumer endpoints
type grpcDispatcher struct {
	config EndpointConfig
	conn   *grpc.ClientConn
	client consumerv1.MessageReceiverClient
	mu     sync.RWMutex
}

// NewGRPCDispatcher creates a new gRPC dispatcher with connection pooling
func NewGRPCDispatcher(config EndpointConfig) (Dispatcher, error) {
	d := &grpcDispatcher{
		config: config,
	}

	if err := d.connect(); err != nil {
		return nil, fmt.Errorf("failed to create gRPC dispatcher: %w", err)
	}

	return d, nil
}

// connect establishes the gRPC connection
func (d *grpcDispatcher) connect() error {
	timeout := time.Duration(d.config.Timeout) * time.Millisecond
	if timeout == 0 {
		timeout = 30 * time.Second
	}

	kpParams := keepalive.ClientParameters{
		Time:                10 * time.Second,
		Timeout:             20 * time.Second,
		PermitWithoutStream: true,
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	conn, err := grpc.DialContext(ctx, d.config.URL,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(kpParams),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("failed to connect to gRPC endpoint %s: %w", d.config.URL, err)
	}

	d.conn = conn
	d.client = consumerv1.NewMessageReceiverClient(conn)

	log.Printf("[GRPCDispatcher] Connected to gRPC endpoint: %s", d.config.URL)
	return nil
}

// ensureConnected checks connection state and reconnects if necessary
func (d *grpcDispatcher) ensureConnected() error {
	d.mu.RLock()
	conn := d.conn
	d.mu.RUnlock()

	if conn == nil {
		return d.connect()
	}

	state := conn.GetState()
	if state == connectivity.TransientFailure || state == connectivity.Shutdown {
		log.Printf("[GRPCDispatcher] Connection in bad state (%v), reconnecting...", state)
		d.mu.Lock()
		if d.conn != nil {
			d.conn.Close()
		}
		d.mu.Unlock()
		return d.connect()
	}

	return nil
}

// Dispatch sends a single message to the gRPC endpoint with retry logic
func (d *grpcDispatcher) Dispatch(ctx context.Context, msg consumer.Message) error {
	if err := d.ensureConnected(); err != nil {
		return err
	}

	protoMsg := &consumerv1.KafkaMessage{
		Topic:     msg.Topic,
		Partition: msg.Partition,
		Offset:    msg.Offset,
		Key:       msg.Key,
		Value:     msg.Value,
		Headers:   msg.Headers,
		Timestamp: msg.Timestamp,
	}

	req := &consumerv1.ReceiveMessageRequest{
		Message: protoMsg,
	}

	return d.dispatchWithRetry(ctx, req)
}

// DispatchBatch sends a batch of messages to the gRPC endpoint
func (d *grpcDispatcher) DispatchBatch(ctx context.Context, msgs []consumer.Message) error {
	if err := d.ensureConnected(); err != nil {
		return err
	}

	protoMsgs := make([]*consumerv1.KafkaMessage, len(msgs))
	for i, msg := range msgs {
		protoMsgs[i] = &consumerv1.KafkaMessage{
			Topic:     msg.Topic,
			Partition: msg.Partition,
			Offset:    msg.Offset,
			Key:       msg.Key,
			Value:     msg.Value,
			Headers:   msg.Headers,
			Timestamp: msg.Timestamp,
		}
	}

	req := &consumerv1.ReceiveBatchRequest{
		Messages: protoMsgs,
	}

	return d.dispatchBatchWithRetry(ctx, req)
}

// Close cleans up the gRPC connection
func (d *grpcDispatcher) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.conn != nil {
		log.Printf("[GRPCDispatcher] Closing connection to %s", d.config.URL)
		return d.conn.Close()
	}
	return nil
}

// dispatchWithRetry attempts gRPC delivery with exponential backoff
func (d *grpcDispatcher) dispatchWithRetry(ctx context.Context, req *consumerv1.ReceiveMessageRequest) error {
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
		// Reconnect if needed before each attempt
		if err := d.ensureConnected(); err != nil {
			lastErr = err
			log.Printf("[GRPCDispatcher] Connection error on attempt %d/%d: %v", attempt, maxAttempts, err)
		} else {
			resp, err := d.client.ReceiveMessage(ctx, req)
			if err == nil {
				if resp.Success {
					log.Printf("[GRPCDispatcher] Successfully delivered message to %s (attempt %d/%d)",
						d.config.URL, attempt, maxAttempts)
					return nil
				}
				// Server returned success=false
				if !resp.Retry {
					return fmt.Errorf("gRPC delivery rejected: %s", resp.Error)
				}
				lastErr = fmt.Errorf("gRPC delivery failed: %s", resp.Error)
			} else {
				lastErr = err
			}
		}

		log.Printf("[GRPCDispatcher] Delivery attempt %d/%d failed for %s: %v",
			attempt, maxAttempts, d.config.URL, lastErr)

		if attempt < maxAttempts {
			delay := calculateBackoff(attempt, initialDelay, maxDelay, d.config.RetryPolicy.BackoffType)
			log.Printf("[GRPCDispatcher] Retrying in %v...", delay)

			select {
			case <-time.After(delay):
				// Continue to next attempt
			case <-ctx.Done():
				return fmt.Errorf("context cancelled during retry: %w", ctx.Err())
			}
		}
	}

	return fmt.Errorf("gRPC delivery failed after %d attempts: %w", maxAttempts, lastErr)
}

// dispatchBatchWithRetry attempts gRPC batch delivery with retry logic
func (d *grpcDispatcher) dispatchBatchWithRetry(ctx context.Context, req *consumerv1.ReceiveBatchRequest) error {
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
		if err := d.ensureConnected(); err != nil {
			lastErr = err
			log.Printf("[GRPCDispatcher] Connection error on attempt %d/%d: %v", attempt, maxAttempts, err)
		} else {
			resp, err := d.client.ReceiveBatch(ctx, req)
			if err == nil {
				// Check if all messages were successful
				allSuccess := true
				for _, result := range resp.Results {
					if !result.Success {
						allSuccess = false
						break
					}
				}
				if allSuccess {
					log.Printf("[GRPCDispatcher] Successfully delivered batch of %d messages to %s (attempt %d/%d)",
						len(req.Messages), d.config.URL, attempt, maxAttempts)
					return nil
				}
				lastErr = fmt.Errorf("some messages in batch failed")
			} else {
				lastErr = err
			}
		}

		log.Printf("[GRPCDispatcher] Batch delivery attempt %d/%d failed for %s: %v",
			attempt, maxAttempts, d.config.URL, lastErr)

		if attempt < maxAttempts {
			delay := calculateBackoff(attempt, initialDelay, maxDelay, d.config.RetryPolicy.BackoffType)
			log.Printf("[GRPCDispatcher] Retrying in %v...", delay)

			select {
			case <-time.After(delay):
				// Continue
			case <-ctx.Done():
				return fmt.Errorf("context cancelled during retry: %w", ctx.Err())
			}
		}
	}

	return fmt.Errorf("gRPC batch delivery failed after %d attempts: %w", maxAttempts, lastErr)
}
