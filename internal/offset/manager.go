package offset

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// OffsetManager tracks processed offsets and manages commits
type OffsetManager interface {
	// MarkProcessed marks a message offset as successfully processed
	MarkProcessed(ctx context.Context, topic string, partition int32, offset int64) error
	// GetLastProcessed returns the last committed offset for a partition
	GetLastProcessed(ctx context.Context, topic string, partition int32) (int64, error)
	// Commit commits the tracked offsets to Kafka
	Commit(ctx context.Context) error
	// ShouldCommit returns true if offsets should be committed
	ShouldCommit() bool
}

// kafkaOffsetManager implements OffsetManager using Kafka's offset store
type kafkaOffsetManager struct {
	consumer     *kafka.Consumer
	offsets      map[topicPartition]int64
	mu           sync.Mutex
	commitTicker *time.Ticker
	done         chan struct{}
}

type topicPartition struct {
	topic     string
	partition int32
}

// NewKafkaOffsetManager creates a new Kafka offset manager
func NewKafkaOffsetManager(consumer *kafka.Consumer) OffsetManager {
	m := &kafkaOffsetManager{
		consumer: consumer,
		offsets:  make(map[topicPartition]int64),
		done:     make(chan struct{}),
	}

	// Start background commit goroutine
	go m.backgroundCommit()

	return m
}

// MarkProcessed marks an offset as processed (but not yet committed)
func (m *kafkaOffsetManager) MarkProcessed(ctx context.Context, topic string, partition int32, offset int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	tp := topicPartition{topic: topic, partition: partition}
	
	// Only update if this offset is higher than what we've seen
	if current, exists := m.offsets[tp]; !exists || offset > current {
		m.offsets[tp] = offset
		log.Printf("[OffsetManager] Marked offset %d for %s:%d", offset, topic, partition)
	}

	return nil
}

// GetLastProcessed returns the last processed offset
func (m *kafkaOffsetManager) GetLastProcessed(ctx context.Context, topic string, partition int32) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	tp := topicPartition{topic: topic, partition: partition}
	if offset, exists := m.offsets[tp]; exists {
		return offset, nil
	}

	// If not in memory, try to get committed offset from Kafka
	committed, err := m.consumer.Committed([]kafka.TopicPartition{{
		Topic:     &topic,
		Partition: partition,
	}}, 5000)
	
	if err != nil {
		return -1, fmt.Errorf("failed to get committed offset: %w", err)
	}

	if len(committed) > 0 && committed[0].Offset >= 0 {
		return int64(committed[0].Offset), nil
	}

	return -1, nil
}

// Commit commits all tracked offsets to Kafka
func (m *kafkaOffsetManager) Commit(ctx context.Context) error {
	m.mu.Lock()
	offsetsToCommit := make([]kafka.TopicPartition, 0, len(m.offsets))
	
	for tp, offset := range m.offsets {
		topic := tp.topic
		part := tp.partition
		// Kafka expects offset + 1 for commit (next offset to consume)
		offsetsToCommit = append(offsetsToCommit, kafka.TopicPartition{
			Topic:     &topic,
			Partition: part,
			Offset:    kafka.Offset(offset + 1),
		})
	}
	m.mu.Unlock()

	if len(offsetsToCommit) == 0 {
		return nil
	}

	// Commit offsets to Kafka
	committed, err := m.consumer.CommitOffsets(offsetsToCommit)
	if err != nil {
		return fmt.Errorf("failed to commit offsets: %w", err)
	}

	log.Printf("[OffsetManager] Committed %d offsets", len(committed))
	
	// Clear committed offsets from tracking
	m.mu.Lock()
	for _, tp := range offsetsToCommit {
		delete(m.offsets, topicPartition{topic: *tp.Topic, partition: tp.Partition})
	}
	m.mu.Unlock()

	return nil
}

// ShouldCommit always returns true for immediate commit after successful delivery
func (m *kafkaOffsetManager) ShouldCommit() bool {
	return true
}

// backgroundCommit periodically commits offsets
func (m *kafkaOffsetManager) backgroundCommit() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := m.Commit(context.Background()); err != nil {
				log.Printf("[OffsetManager] Background commit error: %v", err)
			}
		case <-m.done:
			return
		}
	}
}

// Close stops the background commit goroutine
func (m *kafkaOffsetManager) Close() error {
	close(m.done)
	return nil
}
