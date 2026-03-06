package consumer

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/dispatcher"
	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/offset"
	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/subscription"
)

// Message represents a Kafka message
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   map[string]string
	Timestamp int64
}

// Consumer defines the interface for Kafka consumers
type Consumer interface {
	Start(ctx context.Context) error
	Close() error
}

// kafkaConsumer consumes messages from Kafka and dispatches them
type kafkaConsumer struct {
	consumer     *kafka.Consumer
	config       *kafka.ConfigMap
	topics       []string
	dispatchers  map[string]dispatcher.Dispatcher
	subRepo      subscription.Repository
	offsetMgr    offset.OffsetManager
	mu           sync.RWMutex
}

// NewConsumer creates a new Kafka consumer
func NewConsumer(brokers, groupID, autoOffsetReset string, topics []string) (*kafkaConsumer, error) {
	config := &kafka.ConfigMap{
		"bootstrap.servers":  brokers,
		"group.id":           groupID,
		"auto.offset.reset":  autoOffsetReset,
		"enable.auto.commit": false, // Manual offset management
	}

	c, err := kafka.NewConsumer(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka consumer: %w", err)
	}

	return &kafkaConsumer{
		consumer:    c,
		config:      config,
		topics:      topics,
		dispatchers: make(map[string]dispatcher.Dispatcher),
	}, nil
}

// SetSubscriptionRepository sets the subscription repository
func (c *kafkaConsumer) SetSubscriptionRepository(repo subscription.Repository) {
	c.subRepo = repo
}

// SetOffsetManager sets the offset manager
func (c *kafkaConsumer) SetOffsetManager(mgr offset.OffsetManager) {
	c.offsetMgr = mgr
}

// RegisterDispatcher registers a dispatcher for an endpoint type
func (c *kafkaConsumer) RegisterDispatcher(endpointType string, d dispatcher.Dispatcher) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dispatchers[endpointType] = d
}

// Start begins consuming messages
func (c *kafkaConsumer) Start(ctx context.Context) error {
	if err := c.consumer.SubscribeTopics(c.topics, nil); err != nil {
		return fmt.Errorf("failed to subscribe to topics: %w", err)
	}

	log.Printf("[Consumer] Subscribed to topics: %v", c.topics)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			ev := c.consumer.Poll(100)
			if ev == nil {
				continue
			}

			switch e := ev.(type) {
			case *kafka.Message:
				if err := c.handleMessage(ctx, e); err != nil {
					log.Printf("[Consumer] Error handling message: %v", err)
				}
			case kafka.Error:
				log.Printf("[Consumer] Kafka error: %v", e)
				if e.Code() == kafka.ErrAllBrokersDown {
					return fmt.Errorf("all brokers down: %w", e)
				}
			}
		}
	}
}

// handleMessage processes a single Kafka message
func (c *kafkaConsumer) handleMessage(ctx context.Context, kafkaMsg *kafka.Message) error {
	msg := Message{
		Topic:     *kafkaMsg.TopicPartition.Topic,
		Partition: kafkaMsg.TopicPartition.Partition,
		Offset:    int64(kafkaMsg.TopicPartition.Offset),
		Key:       kafkaMsg.Key,
		Value:     kafkaMsg.Value,
		Timestamp: kafkaMsg.Timestamp.UnixMilli(),
		Headers:   make(map[string]string),
	}

	// Extract headers
	for _, h := range kafkaMsg.Headers {
		msg.Headers[h.Key] = string(h.Value)
	}

	log.Printf("[Consumer] Received message: topic=%s, partition=%d, offset=%d",
		msg.Topic, msg.Partition, msg.Offset)

	// Get subscriptions for this topic
	var subs []dispatcher.Subscription
	var err error
	
	if c.subRepo != nil {
		subs, err = c.subRepo.GetActiveSubscriptions(ctx, msg.Topic)
		if err != nil {
			log.Printf("[Consumer] Failed to get subscriptions: %v", err)
			// Continue with empty subscriptions - message will be committed
		}
	}

	// If no subscriptions found, just commit the offset
	if len(subs) == 0 {
		log.Printf("[Consumer] No active subscriptions for topic %s, committing offset", msg.Topic)
		if c.offsetMgr != nil {
			if err := c.offsetMgr.MarkProcessed(ctx, msg.Topic, msg.Partition, msg.Offset); err != nil {
				return fmt.Errorf("failed to mark offset: %w", err)
			}
			return c.offsetMgr.Commit(ctx)
		}
		return nil
	}

	// Dispatch to each subscription
	allSuccess := true
	for _, sub := range subs {
		if err := c.dispatchToSubscription(ctx, msg, sub); err != nil {
			log.Printf("[Consumer] Failed to dispatch to subscription %s: %v", sub.Name, err)
			allSuccess = false
			// Continue to try other subscriptions
		}
	}

	// Only commit offset if all dispatches succeeded
	if allSuccess {
		if c.offsetMgr != nil {
			if err := c.offsetMgr.MarkProcessed(ctx, msg.Topic, msg.Partition, msg.Offset); err != nil {
				return fmt.Errorf("failed to mark offset: %w", err)
			}
			return c.offsetMgr.Commit(ctx)
		}
	} else {
		log.Printf("[Consumer] Not committing offset %d due to delivery failures", msg.Offset)
	}

	return nil
}

// dispatchToSubscription dispatches a message to a specific subscription
func (c *kafkaConsumer) dispatchToSubscription(ctx context.Context, msg Message, sub dispatcher.Subscription) error {
	c.mu.RLock()
	d, exists := c.dispatchers[sub.EndpointType]
	c.mu.RUnlock()

	if !exists {
		// Create dispatcher on demand
		var newDispatcher dispatcher.Dispatcher
		var err error

		switch sub.EndpointType {
		case "webhook":
			newDispatcher = dispatcher.NewWebhookDispatcher(sub.EndpointConfig)
		case "grpc":
			newDispatcher, err = dispatcher.NewGRPCDispatcher(sub.EndpointConfig)
			if err != nil {
				return fmt.Errorf("failed to create gRPC dispatcher: %w", err)
			}
		default:
			return fmt.Errorf("unsupported endpoint type: %s", sub.EndpointType)
		}

		c.RegisterDispatcher(sub.EndpointType, newDispatcher)
		d = newDispatcher
	}

	log.Printf("[Consumer] Dispatching to %s endpoint: %s", sub.EndpointType, sub.Name)
	
	if err := d.Dispatch(ctx, msg); err != nil {
		return fmt.Errorf("dispatch failed: %w", err)
	}

	return nil
}

// Close cleans up the consumer
func (c *kafkaConsumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Close all dispatchers
	for endpointType, d := range c.dispatchers {
		if err := d.Close(); err != nil {
			log.Printf("[Consumer] Error closing %s dispatcher: %v", endpointType, err)
		}
	}

	return c.consumer.Close()
}

// GetInternalConsumer returns the internal Kafka consumer for offset management
func (c *kafkaConsumer) GetInternalConsumer() *kafka.Consumer {
	return c.consumer
}
