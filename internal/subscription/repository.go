package subscription

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"

	_ "github.com/lib/pq"

	"github.com/ramizmehran/tributary/impl/consumer-proxy/internal/dispatcher"
)

// Repository defines the interface for subscription storage
type Repository interface {
	// GetActiveSubscriptions returns all active subscriptions for a given topic
	GetActiveSubscriptions(ctx context.Context, topic string) ([]dispatcher.Subscription, error)
	// GetAllActiveSubscriptions returns all active subscriptions
	GetAllActiveSubscriptions(ctx context.Context) ([]dispatcher.Subscription, error)
	// Close closes the database connection
	Close() error
}

// postgresRepository implements Repository using PostgreSQL
type postgresRepository struct {
	db *sql.DB
}

// NewPostgresRepository creates a new PostgreSQL subscription repository
func NewPostgresRepository(dsn string) (Repository, error) {
	if dsn == "" {
		return nil, fmt.Errorf("database DSN is required")
	}

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	log.Println("[SubscriptionRepository] Connected to PostgreSQL")
	return &postgresRepository{db: db}, nil
}

// GetActiveSubscriptions returns all active subscriptions for a topic
func (r *postgresRepository) GetActiveSubscriptions(ctx context.Context, topic string) ([]dispatcher.Subscription, error) {
	query := `
		SELECT s.id, s.tenant_id, s.name, t.full_name as topic, s.consumer_group,
		       s.endpoint_type, s.endpoint_config, s.delivery_mode, s.batch_size,
		       s.retry_max_attempts, s.retry_backoff, s.retry_initial_delay_ms, s.retry_max_delay_ms
		FROM subscriptions s
		JOIN topics t ON s.topic_id = t.id
		WHERE t.full_name = $1 AND s.is_active = true
	`

	return r.querySubscriptions(ctx, query, topic)
}

// GetAllActiveSubscriptions returns all active subscriptions
func (r *postgresRepository) GetAllActiveSubscriptions(ctx context.Context) ([]dispatcher.Subscription, error) {
	query := `
		SELECT s.id, s.tenant_id, s.name, t.full_name as topic, s.consumer_group,
		       s.endpoint_type, s.endpoint_config, s.delivery_mode, s.batch_size,
		       s.retry_max_attempts, s.retry_backoff, s.retry_initial_delay_ms, s.retry_max_delay_ms
		FROM subscriptions s
		JOIN topics t ON s.topic_id = t.id
		WHERE s.is_active = true
	`

	return r.querySubscriptions(ctx, query)
}

// querySubscriptions executes a query and returns subscriptions
func (r *postgresRepository) querySubscriptions(ctx context.Context, query string, args ...interface{}) ([]dispatcher.Subscription, error) {
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query subscriptions: %w", err)
	}
	defer rows.Close()

	var subscriptions []dispatcher.Subscription
	for rows.Next() {
		var sub dispatcher.Subscription
		var endpointConfigJSON []byte

		err := rows.Scan(
			&sub.ID,
			&sub.TenantID,
			&sub.Name,
			&sub.Topic,
			&sub.ConsumerGroup,
			&sub.EndpointType,
			&endpointConfigJSON,
			&sub.DeliveryMode,
			&sub.BatchSize,
			&sub.RetryMaxAttempts,
			&sub.RetryBackoff,
			&sub.RetryInitialDelayMs,
			&sub.RetryMaxDelayMs,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan subscription: %w", err)
		}

		if err := json.Unmarshal(endpointConfigJSON, &sub.EndpointConfig); err != nil {
			log.Printf("[SubscriptionRepository] Failed to unmarshal endpoint config for subscription %s: %v", sub.ID, err)
			continue
		}

		// Populate retry policy from subscription fields
		sub.EndpointConfig.RetryPolicy = dispatcher.RetryPolicy{
			MaxAttempts:    sub.RetryMaxAttempts,
			BackoffType:    sub.RetryBackoff,
			InitialDelayMs: sub.RetryInitialDelayMs,
			MaxDelayMs:     sub.RetryMaxDelayMs,
		}

		sub.IsActive = true
		subscriptions = append(subscriptions, sub)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating subscriptions: %w", err)
	}

	return subscriptions, nil
}

// Close closes the database connection
func (r *postgresRepository) Close() error {
	if r.db != nil {
		return r.db.Close()
	}
	return nil
}

// MemoryRepository is an in-memory implementation for testing
type MemoryRepository struct {
	subscriptions []dispatcher.Subscription
}

// NewMemoryRepository creates an in-memory subscription repository
func NewMemoryRepository(subs []dispatcher.Subscription) Repository {
	return &MemoryRepository{subscriptions: subs}
}

// GetActiveSubscriptions returns active subscriptions for a topic from memory
func (r *MemoryRepository) GetActiveSubscriptions(ctx context.Context, topic string) ([]dispatcher.Subscription, error) {
	var result []dispatcher.Subscription
	for _, sub := range r.subscriptions {
		if sub.Topic == topic && sub.IsActive {
			result = append(result, sub)
		}
	}
	return result, nil
}

// GetAllActiveSubscriptions returns all active subscriptions from memory
func (r *MemoryRepository) GetAllActiveSubscriptions(ctx context.Context) ([]dispatcher.Subscription, error) {
	var result []dispatcher.Subscription
	for _, sub := range r.subscriptions {
		if sub.IsActive {
			result = append(result, sub)
		}
	}
	return result, nil
}

// Close is a no-op for memory repository
func (r *MemoryRepository) Close() error {
	return nil
}
