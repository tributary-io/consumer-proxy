package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/config"
	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/consumer"
	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/dispatcher"
	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/offset"
	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/subscription"
)

func main() {
	log.Println("Starting Tributary Consumer Proxy...")

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize subscription repository
	var subRepo subscription.Repository
	if cfg.OffsetStore.Type == "postgres" && cfg.OffsetStore.DSN != "" {
		subRepo, err = subscription.NewPostgresRepository(cfg.OffsetStore.DSN)
		if err != nil {
			log.Printf("Warning: Failed to connect to PostgreSQL: %v", err)
			log.Println("Falling back to in-memory subscription repository")
			subRepo = subscription.NewMemoryRepository(getDefaultSubscriptions())
		}
	} else {
		log.Println("Using in-memory subscription repository")
		subRepo = subscription.NewMemoryRepository(getDefaultSubscriptions())
	}
	defer subRepo.Close()

	// Initialize consumer
	topics := cfg.Kafka.Topics
	if len(topics) == 0 {
		topics = []string{"tributary-events"}
	}

	c, err := consumer.NewConsumer(
		cfg.Kafka.Brokers,
		cfg.Kafka.GroupID,
		cfg.Kafka.AutoOffsetReset,
		topics,
	)
	if err != nil {
		log.Fatalf("Failed to create Kafka consumer: %v", err)
	}
	defer c.Close()

	// Set subscription repository
	c.SetSubscriptionRepository(subRepo)

	// Initialize offset manager
	offsetMgr := offset.NewKafkaOffsetManager(c.GetInternalConsumer())
	c.SetOffsetManager(offsetMgr)

	// Pre-create dispatchers for known endpoint types
	// These will be reused across subscriptions
	if cfg.Dispatcher.Type == "webhook" {
		endpointConfig := dispatcher.EndpointConfig{
			Type:     "webhook",
			URL:      cfg.Dispatcher.TargetURL,
			Timeout:  int(cfg.Dispatcher.Timeout.Milliseconds()),
			RetryPolicy: dispatcher.RetryPolicy{
				MaxAttempts:    cfg.Dispatcher.RetryCount,
				BackoffType:    "exponential",
				InitialDelayMs: 500,
				MaxDelayMs:     60000,
			},
		}
		d := dispatcher.NewWebhookDispatcher(endpointConfig)
		c.RegisterDispatcher("webhook", d)
		log.Printf("Registered webhook dispatcher for URL: %s", cfg.Dispatcher.TargetURL)
	} else if cfg.Dispatcher.Type == "grpc" {
		endpointConfig := dispatcher.EndpointConfig{
			Type:     "grpc",
			URL:      cfg.Dispatcher.TargetURL,
			Timeout:  int(cfg.Dispatcher.Timeout.Milliseconds()),
			RetryPolicy: dispatcher.RetryPolicy{
				MaxAttempts:    cfg.Dispatcher.RetryCount,
				BackoffType:    "exponential",
				InitialDelayMs: 500,
				MaxDelayMs:     60000,
			},
		}
		d, err := dispatcher.NewGRPCDispatcher(endpointConfig)
		if err != nil {
			log.Fatalf("Failed to create gRPC dispatcher: %v", err)
		}
		c.RegisterDispatcher("grpc", d)
		log.Printf("Registered gRPC dispatcher for URL: %s", cfg.Dispatcher.TargetURL)
	}

	// Handle signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		log.Printf("Received signal: %v. Shutting down...", sig)
		cancel()
	}()

	// Start consuming
	log.Printf("Consuming from topics: %v", topics)
	if err := c.Start(ctx); err != nil && err != context.Canceled {
		log.Fatalf("Consumer error: %v", err)
	}

	log.Println("Tributary Consumer Proxy stopped.")
}

// getDefaultSubscriptions returns default subscriptions for testing
func getDefaultSubscriptions() []dispatcher.Subscription {
	return []dispatcher.Subscription{
		{
			ID:            "test-webhook-sub",
			Name:          "test-webhook",
			Topic:         "tributary-events",
			ConsumerGroup: "tributary-consumer-proxy",
			EndpointType:  "webhook",
			EndpointConfig: dispatcher.EndpointConfig{
				Type:    "webhook",
				URL:     getEnv("TEST_WEBHOOK_URL", "http://localhost:8080/webhook"),
				Timeout: 30000,
				RetryPolicy: dispatcher.RetryPolicy{
					MaxAttempts:    5,
					BackoffType:    "exponential",
					InitialDelayMs: 500,
					MaxDelayMs:     60000,
				},
			},
			DeliveryMode:     "single",
			RetryMaxAttempts: 5,
			RetryBackoff:     "exponential",
			IsActive:         true,
		},
	}
}

func getEnv(key, defaultValue string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return defaultValue
}
