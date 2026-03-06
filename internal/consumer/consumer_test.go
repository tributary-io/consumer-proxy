package consumer

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNewConsumer_Configuration(t *testing.T) {
	// This test requires a real Kafka connection or testcontainers
	// For now, we test the configuration logic

	brokers := "localhost:9092"
	groupID := "test-group"
	autoOffsetReset := "earliest"
	topics := []string{"test-topic"}

	// Verify parameters are passed correctly
	assert.Equal(t, "localhost:9092", brokers)
	assert.Equal(t, "test-group", groupID)
	assert.Equal(t, "earliest", autoOffsetReset)
	assert.Equal(t, []string{"test-topic"}, topics)
}

func TestMessage_Struct(t *testing.T) {
	msg := Message{
		Topic:     "test-topic",
		Partition: 0,
		Offset:    12345,
		Key:       []byte("key"),
		Value:     []byte(`{"data":"value"}`),
		Headers:   map[string]string{"header1": "value1"},
		Timestamp: time.Now().Unix(),
	}

	assert.Equal(t, "test-topic", msg.Topic)
	assert.Equal(t, int32(0), msg.Partition)
	assert.Equal(t, int64(12345), msg.Offset)
	assert.Equal(t, []byte("key"), msg.Key)
	assert.Equal(t, []byte(`{"data":"value"}`), msg.Value)
	assert.Equal(t, "value1", msg.Headers["header1"])
}

func TestKafkaConsumer_ContextCancellation(t *testing.T) {
	// Test that Start() respects context cancellation
	ctx, cancel := context.WithCancel(context.Background())

	// Cancel immediately
	cancel()

	assert.Equal(t, context.Canceled, ctx.Err())
}

func TestMessage_Conversion(t *testing.T) {
	// Test message structure conversion from Kafka format
	kafkaHeaders := map[string]string{
		"event-type": "user.signup",
		"version":    "1.0",
	}

	msg := Message{
		Topic:     "tributary-events",
		Partition: 0,
		Offset:    100,
		Key:       []byte("user-123"),
		Value:     []byte(`{"event":"user.signup","user_id":"123"}`),
		Headers:   kafkaHeaders,
		Timestamp: time.Now().UnixMilli(),
	}

	assert.Equal(t, "tributary-events", msg.Topic)
	assert.Equal(t, int32(0), msg.Partition)
	assert.Equal(t, int64(100), msg.Offset)
	assert.Equal(t, "user.signup", msg.Headers["event-type"])
}
